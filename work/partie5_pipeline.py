"""UrgenceNet.ma - Partie 5 : pipeline de production Spark-Kafka.

Kafka (urgences) -> nettoyage + dédoublonnage (watermark) -> enrichissement (jointure stream-static facilities
+ wait_band) -> Silver Parquet (city, event_date) -> fenêtres tumbling / sliding / session -> Gold Delta Lake.

Requêtes :
  silver_clean     : Parquet  s3a://lake/silver/urgences_clean/          (partitionné city, event_date)
  gold_tumbling    : Delta    s3a://lake/gold/kpi_facility_10min/        (fenêtre 10 min, sink Delta natif)
  gold_sliding     : Delta    s3a://lake/gold/kpi_priority_sliding/      (fenêtre 10 min / 5 min, foreachBatch idempotent)
  gold_sessions    : Delta    s3a://lake/gold/triage_desk_sessions/      (session_window 5 min par desk_id)
Checkpoints : s3a://lake/checkpoints/partie5/<requête>/

Lancement :
  docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
     --conf spark.jars.ivy=/tmp/.ivy2 \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,io.delta:delta-spark_2.12:3.1.0 \
     /opt/spark/work-dir/partie5_pipeline.py
"""
import argparse
import json

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

LAKE = "s3a://lake"

# Schéma de la Partie 3 (partie3_dataframe.py)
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
FACILITY_SCHEMA = T.StructType([
    T.StructField("facility_id", T.StringType(), False),
    T.StructField("name", T.StringType(), False),
    T.StructField("city", T.StringType(), False),
    T.StructField("hospital_group", T.StringType(), False),
    T.StructField("type", T.StringType(), False),
    T.StructField("beds", T.IntegerType(), False),
    T.StructField("latitude", T.DoubleType(), False),
    T.StructField("longitude", T.DoubleType(), False),
])


def build_spark():
    return (
        SparkSession.builder
        .appName("UrgenceNet-Partie5-Pipeline")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


class KafkaOffsetCommitter(StreamingQueryListener):
    """Observabilité uniquement : après chaque micro-batch de silver_clean, recopie les offsets traités
    dans le consumer group Kafka `group_id`, pour que `kafka-consumer-groups.sh --describe` montre la
    progression et le lag. Spark ne relit JAMAIS ces offsets : la reprise s'appuie sur le checkpoint."""

    def __init__(self, spark, bootstrap, group_id, query_name):
        super().__init__()
        self.query_name = query_name
        jvm = spark._jvm
        self.jvm = jvm
        props = jvm.java.util.Properties()
        props.put("bootstrap.servers", bootstrap)
        props.put("group.id", group_id)
        props.put("enable.auto.commit", "false")
        props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
        props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
        self.consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer(props)

    def onQueryStarted(self, event):
        print(f"[START] {event.name} id={event.id} runId={event.runId}", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        if p.name != self.query_name or not p.sources:
            return
        end = p.sources[0].endOffset
        offsets = json.loads(end) if isinstance(end, str) else end
        if not offsets:
            return
        jmap = self.jvm.java.util.HashMap()
        for topic, parts in offsets.items():
            for part, off in parts.items():
                tp = self.jvm.org.apache.kafka.common.TopicPartition(topic, int(part))
                jmap.put(tp, self.jvm.org.apache.kafka.clients.consumer.OffsetAndMetadata(int(off)))
        try:
            self.consumer.commitSync(jmap)
        except Exception as exc:  # noqa: BLE001 - l'observabilité ne doit jamais casser le pipeline
            print(f"[OFFSETS] commit Kafka ignoré : {exc}", flush=True)
            return
        et = p.eventTime or {}
        print(f"[PROGRESS] {p.name} batch={p.batchId} lignes={p.numInputRows} endOffset={offsets} "
              f"watermark={et.get('watermark')}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[STOP] id={event.id} exception={event.exception}", flush=True)


def idempotent_delta_writer(path, app_id, label):
    """foreachBatch -> Delta avec txnAppId/txnVersion : si un batch est rejoué après une panne,
    Delta reconnaît (appId, batchId) déjà commité et ignore l'écriture (idempotence)."""

    def write(batch_df, batch_id):
        batch_df = batch_df.cache()
        n = batch_df.count()
        if n:
            (batch_df.write.format("delta").mode("append")
             .option("txnAppId", app_id).option("txnVersion", batch_id)
             .save(path))
            print(f"[{label}] batch={batch_id} lignes écrites={n}", flush=True)
            batch_df.orderBy(*batch_df.columns[:2]).show(10, truncate=False)
        batch_df.unpersist()

    return write


def main():
    parser = argparse.ArgumentParser(description="UrgenceNet.ma - Partie 5 pipeline de production")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="urgences")
    parser.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"],
                        help="Utilisé uniquement au premier démarrage (ensuite : checkpoint)")
    parser.add_argument("--facilities", default="file:///opt/spark/work-dir/facilities.json")
    parser.add_argument("--watermark", default="10 minutes")
    parser.add_argument("--trigger", default="60 seconds", help="Intervalle des micro-batches")
    parser.add_argument("--group-id", default="urgencenet-partie5-silver")
    parser.add_argument("--duration", type=int, default=0, help="Arrêt automatique après N secondes (0 = Ctrl+C)")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(KafkaOffsetCommitter(spark, args.bootstrap, args.group_id, "silver_clean"))
    print("Spark", spark.version, "| master", spark.sparkContext.master, flush=True)

    facilities = (
        spark.read.option("multiLine", "true").schema(FACILITY_SCHEMA).json(args.facilities)
        .select("facility_id", F.col("name").alias("facility_name"), "hospital_group",
                F.col("type").alias("facility_type"), "beds")
        .cache()
    )
    print("Référentiel facilities :", facilities.count(), "établissements", flush=True)

    def clean_stream():
        """Source Kafka -> colonnes typées -> nettoyage -> dédoublonnage sous watermark -> enrichissement."""
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", 20000)
            .load()
        )
        parsed = (
            raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
                       F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"))
            .select("e.*", "kafka_partition", "kafka_offset")
            .withColumn("event_ts", F.to_timestamp("event_time"))
            # 1. Nettoyage : messages illisibles ou incomplets écartés
            .filter(F.col("visit_id").isNotNull() & F.col("status").isNotNull()
                    & F.col("event_ts").isNotNull() & F.col("facility_id").isNotNull())
        )
        # 1. Dédoublonnage (visit_id, status) combiné au watermark : l'état d'une clé est purgé une fois
        #    le watermark dépassé, ce qui borne la mémoire (contrairement à dropDuplicates sans event_time
        #    dans la clé, dont l'état grossirait indéfiniment).
        deduped = (
            parsed.withWatermark("event_ts", args.watermark)
            .dropDuplicatesWithinWatermark(["visit_id", "status"])
        )
        # 2. Enrichissement : jointure stream-static (référentiel diffusé à tous les executors) + wait_band
        return (
            deduped.join(F.broadcast(facilities), "facility_id", "left")
            .withColumn("wait_band",
                        F.when(F.col("wait_minutes").isNull(), F.lit(None))
                        .when(F.col("wait_minutes") < 15, "court")
                        .when(F.col("wait_minutes") <= 45, "moyen")
                        .otherwise("long"))
            .withColumn("event_date", F.to_date("event_ts"))
        )

    cp = f"{LAKE}/checkpoints/partie5"

    # 3. Sink Silver : Parquet partitionné par city et date
    q_silver = (
        clean_stream().writeStream.queryName("silver_clean")
        .format("parquet")
        .option("path", f"{LAKE}/silver/urgences_clean/")
        .option("checkpointLocation", f"{cp}/silver_clean")
        .partitionBy("city", "event_date")
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 4a. Fenêtre tumbling 10 min par établissement -> 5. Gold Delta (sink Delta natif, transactionnel)
    tumbling = (
        clean_stream()
        .groupBy(F.window("event_ts", "10 minutes"), "facility_id", "facility_name", "city", "hospital_group")
        .agg(
            F.sum(F.when(F.col("status") == "ARRIVED", 1).otherwise(0)).alias("nb_passages"),
            F.sum(F.when(F.col("status") == "CARE_STARTED", 1).otherwise(0)).alias("nb_prises_en_charge"),
            F.round(F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))), 2)
            .alias("delai_attente_moyen"),
        )
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "facility_id", "facility_name", "city", "hospital_group",
                "nb_passages", "nb_prises_en_charge", "delai_attente_moyen")
    )
    q_tumbling = (
        tumbling.writeStream.queryName("gold_tumbling")
        .format("delta")
        .option("checkpointLocation", f"{cp}/gold_tumbling")
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .start(f"{LAKE}/gold/kpi_facility_10min/")
    )

    # 4b. Fenêtre sliding 10 min glissant toutes les 5 min : taux de cas prioritaires (priorité 1-2 / TRIAGED)
    sliding = (
        clean_stream().filter(F.col("status") == "TRIAGED")
        .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), "facility_id", "city", "hospital_group")
        .agg(
            F.count("*").alias("nb_tries"),
            F.sum(F.when(F.col("priority") <= 2, 1).otherwise(0)).alias("nb_prioritaires"),
        )
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "facility_id", "city", "hospital_group", "nb_tries", "nb_prioritaires",
                F.round(F.col("nb_prioritaires") / F.col("nb_tries"), 3).alias("taux_prioritaires"))
    )
    q_sliding = (
        sliding.writeStream.queryName("gold_sliding")
        .foreachBatch(idempotent_delta_writer(f"{LAKE}/gold/kpi_priority_sliding/", "urgencenet-gold-sliding",
                                              "SLIDING"))
        .option("checkpointLocation", f"{cp}/gold_sliding")
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 4c. Fenêtre session par desk_id (inactivité 5 min) : durée de la session d'activité d'un poste de triage
    sessions = (
        clean_stream().filter((F.col("status") == "TRIAGED") & F.col("desk_id").isNotNull())
        .groupBy(F.session_window("event_ts", "5 minutes"), "desk_id", "facility_id", "city", "hospital_group")
        .agg(F.count("*").alias("nb_triages"),
             F.min("event_ts").alias("premier_triage"), F.max("event_ts").alias("dernier_triage"))
        .select(F.col("session_window.start").alias("session_start"),
                F.col("session_window.end").alias("session_end"),
                "desk_id", "facility_id", "city", "hospital_group", "nb_triages",
                "premier_triage", "dernier_triage",
                F.round((F.unix_timestamp("session_window.end") - F.unix_timestamp("session_window.start")) / 60, 1)
                .alias("duree_session_min"))
    )
    q_sessions = (
        sessions.writeStream.queryName("gold_sessions")
        .foreachBatch(idempotent_delta_writer(f"{LAKE}/gold/triage_desk_sessions/", "urgencenet-gold-sessions",
                                              "SESSIONS"))
        .option("checkpointLocation", f"{cp}/gold_sessions")
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .start()
    )

    queries = [q_silver, q_tumbling, q_sliding, q_sessions]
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
