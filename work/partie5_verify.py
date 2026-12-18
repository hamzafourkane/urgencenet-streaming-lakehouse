"""UrgenceNet.ma - Partie 5 : preuve de reprise sans perte ni doublon.

Compare le contenu Silver (s3a://lake/silver/urgences_clean/) avec les messages présents dans Kafka
jusqu'aux derniers offsets enregistrés dans le checkpoint de la requête silver_clean.
  - doublons Silver : aucune coordonnée Kafka (partition, offset) ni aucun couple (visit_id, status) en double ;
  - perte : tout message Kafka absent de Silver doit s'expliquer (doublon supprimé ou événement sous le watermark).
À lancer avant l'arrêt et après le redémarrage (job pipeline arrêté ou entre deux micro-batches).
"""
import json

from pyspark.sql import SparkSession, functions as F, types as T

LAKE = "s3a://lake"
SILVER = f"{LAKE}/silver/urgences_clean/"
OFFSETS_DIR = f"{LAKE}/checkpoints/partie5/silver_clean/offsets"
SCHEMA = T.StructType([
    T.StructField("visit_id", T.StringType()), T.StructField("status", T.StringType()),
    T.StructField("event_time", T.StringType()),
])


def latest_checkpoint_offsets(spark):
    """offsets/<N> est écrit AVANT le batch N (plan), commits/<N> APRÈS son écriture réussie :
    on prend donc le dernier batch présent dans commits/ et on lit ses offsets (dernière ligne)."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(OFFSETS_DIR.replace("/offsets", "/commits"))
    fs = path.getFileSystem(conf)
    batches = [int(s.getPath().getName()) for s in fs.listStatus(path) if s.getPath().getName().isdigit()]
    last = max(batches)
    text = "\n".join(r.value for r in spark.read.text(f"{OFFSETS_DIR}/{last}").collect())
    return last, json.loads(text.strip().splitlines()[-1]), text


def batch_ranges(spark, last):
    """Pour chaque micro-batch commité : plage d'offsets lue par partition et watermark appliqué aux retardataires.
    Avec plusieurs opérateurs à état, Spark filtre les retards du batch N avec le watermark du batch N-1."""
    rows, prev_end, prev_wm = [], {}, 0
    for n in range(last + 1):
        lines = [r.value for r in spark.read.text(f"{OFFSETS_DIR}/{n}").collect()]
        meta, end = json.loads(lines[-2]), json.loads(lines[-1])["urgences"]
        for part, off in end.items():
            rows.append((n, int(part), int(prev_end.get(part, 0)), int(off), int(prev_wm)))
        prev_end, prev_wm = end, meta["batchWatermarkMs"]
    return spark.createDataFrame(rows, "batch int, p int, debut long, fin long, wm_ms long")


def main():
    spark = (
        SparkSession.builder.appName("UrgenceNet-Partie5-Verify")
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

    batch_id, offsets, raw_text = latest_checkpoint_offsets(spark)
    print(f"=== Dernier fichier checkpoint offsets : {OFFSETS_DIR}/{batch_id}")
    print(raw_text)
    end = offsets["urgences"]

    silver = spark.read.parquet(SILVER).cache()
    total = silver.count()
    dup_coords = silver.groupBy("kafka_partition", "kafka_offset").count().filter("count > 1").count()
    dup_keys = silver.groupBy("visit_id", "status").count().filter("count > 1").count()
    print(f"=== Silver : {total} lignes | doublons (partition, offset) = {dup_coords} | "
          f"doublons (visit_id, status) = {dup_keys}")
    silver.groupBy("kafka_partition").agg(F.count("*").alias("lignes"), F.max("kafka_offset").alias("max_offset")) \
        .orderBy("kafka_partition").show()

    ending = json.dumps({"urgences": {p: int(o) for p, o in end.items()}})
    kafka = (
        spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "urgences").option("startingOffsets", "earliest")
        .option("endingOffsets", ending).load()
        .select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("kafka_partition", "kafka_offset", "e.*")
        .withColumn("event_ts", F.to_timestamp("event_time"))
        .cache()
    )
    n_kafka = kafka.count()
    missing = kafka.join(silver.select("kafka_partition", "kafka_offset"),
                         ["kafka_partition", "kafka_offset"], "left_anti")
    keys_in_silver = silver.select("visit_id", "status").distinct().withColumn("in_silver", F.lit(True))
    ranges = F.broadcast(batch_ranges(spark, batch_id))
    classified = (
        missing.join(keys_in_silver, ["visit_id", "status"], "left")
        .join(ranges, (F.col("kafka_partition") == F.col("p")) & (F.col("kafka_offset") >= F.col("debut"))
              & (F.col("kafka_offset") < F.col("fin")), "left")
        .withColumn("watermark", F.timestamp_millis("wm_ms"))
        .withColumn("raison", F.when(F.col("in_silver"), "doublon supprimé (visit_id, status déjà en Silver)")
                    .when(F.col("event_ts").isNull(), "message illisible")
                    .when(F.col("event_ts") <= F.col("watermark"), "retard : sous le watermark de son batch")
                    .otherwise("PERTE INEXPLIQUEE"))
    )
    print(f"=== Kafka (jusqu'aux offsets du checkpoint) : {n_kafka} messages | absents de Silver : {missing.count()}")
    classified.groupBy("raison").count().show(truncate=False)
    print("Messages absents qui ne sont pas des doublons :")
    classified.filter(~F.col("raison").startswith("doublon")) \
        .select("kafka_partition", "kafka_offset", "visit_id", "status", "event_time", "batch", "watermark").orderBy("batch").show(40, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
