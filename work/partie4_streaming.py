"""UrgenceNet.ma - Partie 4 : Structured Streaming depuis Kafka.

Requêtes lancées dans la même application Spark :
  Q1 raw_console      : flux brut typé -> console (append)
  Q2 bronze_raw       : flux brut JSON -> s3a://lake/bronze/urgences_raw/ (checkpoint dédié)
  Q3 triage_counts    : passages TRIAGED par ville et priorité -> console (complete)
  Q4 windowed_wm      : comptage par fenêtre de 5 min et ville avec watermark 10 min -> console (update)
  Q5 late_monitor     : journalise les événements arrivés sous le watermark (foreachBatch)

Lancement (depuis l'hôte) :
  docker exec -it spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
      /opt/spark/work-dir/partie4_streaming.py
Producteur (autre terminal) :
  docker exec jupyter-pyspark python /home/jovyan/work/producer.py --mode kafka --rate 20
"""
import argparse
import threading
from datetime import datetime

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

# Schéma identique à celui de la Partie 3 (partie3_dataframe.py) : event_time lu en chaîne puis converti.
EVENT_SCHEMA = T.StructType([
    T.StructField("visit_id", T.StringType(), False),
    T.StructField("patient_id", T.StringType(), False),
    T.StructField("facility_id", T.StringType(), False),
    T.StructField("city", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("priority", T.IntegerType(), True),
    T.StructField("wait_minutes", T.IntegerType(), True),
    T.StructField("department", T.StringType(), True),
    T.StructField("desk_id", T.StringType(), True),
    T.StructField("transfer_to", T.StringType(), True),
    T.StructField("event_time", T.StringType(), False),
])

# État partagé (driver) : watermark courant de la requête fenêtrée et max event_time observé.
WM_STATE = {"watermark": None, "max_event_time": None, "lock": threading.Lock()}


def parse_ts(value):
    if not value:
        return None
    return datetime.strptime(value[:19], "%Y-%m-%dT%H:%M:%S")


class WatermarkLogger(StreamingQueryListener):
    """Affiche, pour chaque micro-batch de la requête fenêtrée, le watermark et les lignes ignorées."""

    def onQueryStarted(self, event):
        print(f"[LISTENER] requête démarrée : {event.name} (id={event.id})", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        if p.name != "windowed_wm":
            return
        et = p.eventTime or {}
        dropped = sum(op.numRowsDroppedByWatermark for op in (p.stateOperators or []))
        with WM_STATE["lock"]:
            if et.get("watermark"):
                WM_STATE["watermark"] = parse_ts(et["watermark"])
        print(f"[WATERMARK] batch={p.batchId} lignes_entrée={p.numInputRows} "
              f"max_event_time={et.get('max')} watermark={et.get('watermark')} "
              f"lignes_ignorées_par_watermark={dropped}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[LISTENER] requête terminée : id={event.id} exception={event.exception}", flush=True)


def log_late_events(batch_df, batch_id):
    """Q5 : repère les événements dont event_time est déjà sous le watermark au moment où ils arrivent."""
    rows = batch_df.select("visit_id", "status", "city", "event_ts", "kafka_partition", "kafka_offset").collect()
    if not rows:
        return
    with WM_STATE["lock"]:
        watermark = WM_STATE["watermark"]
        if watermark is not None and watermark.year == 1970:  # watermark initial (aucune donnée encore)
            watermark = None
        batch_max = max(r.event_ts for r in rows if r.event_ts is not None)
        # Retard mesuré par rapport au max event_time des batches PRÉCÉDENTS (et non du batch courant).
        prev_max = WM_STATE["max_event_time"]
        WM_STATE["max_event_time"] = max(batch_max, prev_max) if prev_max else batch_max
    if prev_max is None:
        return
    for r in rows:
        if r.event_ts is None:
            continue
        delay_min = (prev_max - r.event_ts).total_seconds() / 60.0
        if watermark is not None and r.event_ts < watermark:
            print(f"[LATE-DROPPED] batch={batch_id} visit={r.visit_id} status={r.status} city={r.city} "
                  f"event_time={r.event_ts} watermark={watermark} retard≈{delay_min:.1f} min "
                  f"(kafka p{r.kafka_partition}/o{r.kafka_offset}) -> ignoré par l'agrégation fenêtrée",
                  flush=True)
        elif delay_min >= 5:
            print(f"[LATE-ACCEPTED] batch={batch_id} visit={r.visit_id} status={r.status} city={r.city} "
                  f"event_time={r.event_ts} watermark={watermark} retard≈{delay_min:.1f} min "
                  f"-> encore pris en compte (au-dessus du watermark)", flush=True)


def main():
    parser = argparse.ArgumentParser(description="UrgenceNet.ma - Partie 4 Structured Streaming")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="urgences")
    parser.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    parser.add_argument("--bronze-out", default="s3a://lake/bronze/urgences_raw/")
    parser.add_argument("--checkpoint-root", default="s3a://lake/checkpoints/partie4/")
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument("--duration", type=int, default=0, help="Arrêt automatique après N secondes (0 = Ctrl+C)")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Partie4-Streaming")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(WatermarkLogger())
    print("Spark", spark.version, "| master", spark.sparkContext.master, flush=True)

    # 1. Source Kafka : table infinie (key, value, topic, partition, offset, timestamp...)
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2. value (binaire) -> colonnes typées avec from_json et le schéma de la Partie 3
    events = (
        kafka_df.select(
            F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("e.*", "kafka_partition", "kafka_offset", "kafka_timestamp")
        .withColumn("event_ts", F.to_timestamp("event_time"))
    )

    cp = args.checkpoint_root.rstrip("/")

    # Q1. Flux brut -> console (append)
    q1 = (
        events.select("visit_id", "patient_id", "facility_id", "city", "status", "priority",
                      "wait_minutes", "department", "desk_id", "transfer_to", "event_time", "kafka_partition")
        .writeStream.queryName("raw_console").format("console")
        .outputMode("append").option("truncate", "false").option("numRows", 10)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # Q2. Flux brut (JSON) -> Bronze, checkpoint dédié
    q2 = (
        events.drop("event_ts")
        .writeStream.queryName("bronze_raw").format("json")
        .option("path", args.bronze_out)
        .option("ignoreNullFields", "false")  # garder les champs null : copie fidèle du message Kafka
        .option("checkpointLocation", f"{cp}/bronze_raw")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # Q3. Passages TRIAGED par ville et priorité -> console (complete)
    q3 = (
        events.filter(F.col("status") == "TRIAGED")
        .groupBy("city", "priority").count()
        .orderBy("city", "priority")
        .writeStream.queryName("triage_counts").format("console")
        .outputMode("complete").option("truncate", "false").option("numRows", 40)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # Q4. Watermark de 10 minutes sur event_time + fenêtre de 5 minutes par ville (update)
    q4 = (
        events.withWatermark("event_ts", "10 minutes")
        .groupBy(F.window("event_ts", "5 minutes"), "city")
        .agg(F.count("*").alias("evenements"))
        .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "city", "evenements")
        .writeStream.queryName("windowed_wm").format("console")
        .outputMode("update").option("truncate", "false").option("numRows", 20)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # Q5. Journal des événements en retard (comparés au watermark de Q4)
    q5 = (
        events.writeStream.queryName("late_monitor")
        .foreachBatch(log_late_events)
        .trigger(processingTime=args.trigger)
        .start()
    )

    queries = [q1, q2, q3, q4, q5]
    print("Requêtes actives :", [q.name for q in queries], flush=True)
    try:
        if args.duration > 0:
            spark.streams.awaitAnyTermination(args.duration)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Arrêt demandé (Ctrl+C).", flush=True)
    finally:
        for q in queries:
            try:
                q.stop()
            except Exception as exc:  # noqa: BLE001
                print("Arrêt", q.name, ":", exc)
        spark.stop()


if __name__ == "__main__":
    main()
