"""Éléments partagés par les scripts PySpark de la Partie 6."""
from pyspark.sql import SparkSession, types as T

LAKE = "s3a://lake"
BRONZE = f"{LAKE}/bronze/history_graph/"
SILVER = f"{LAKE}/silver/urgences_history_graph/"
OUT = f"{LAKE}/gold/graph_analysis"
WORK = "/opt/spark/work-dir"

# Schémas de la Partie 3
EVENT_SCHEMA = T.StructType(
    [T.StructField(c, T.StringType()) for c in ("visit_id", "patient_id", "facility_id", "city", "status")]
    + [T.StructField(c, T.IntegerType()) for c in ("priority", "wait_minutes")]
    + [T.StructField(c, T.StringType()) for c in ("department", "desk_id", "transfer_to", "event_time")]
)
FACILITY_SCHEMA = T.StructType(
    [T.StructField(c, T.StringType()) for c in ("facility_id", "name", "city", "hospital_group", "type")]
    + [T.StructField("beds", T.IntegerType())]
    + [T.StructField(c, T.DoubleType()) for c in ("latitude", "longitude")]
)


def build_spark(app_name):
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        # Chaque écriture "overwrite" remplace tout le dossier visé : relancer un script donne le même résultat.
        .config("spark.sql.sources.partitionOverwriteMode", "static")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_facilities(spark):
    return spark.read.option("multiLine", "true").schema(FACILITY_SCHEMA).json(f"file://{WORK}/facilities.json")


def save(df, name):
    """Écrit un résultat en Parquet, séparé par groupe hospitalier."""
    df.repartition(1).write.mode("overwrite").partitionBy("hospital_group").parquet(f"{OUT}/{name}/")
    print(f"[PARQUET] {OUT}/{name}/", flush=True)
