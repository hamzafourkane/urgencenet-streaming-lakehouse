import argparse
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T


def resolve_input_path(filename: str) -> str:
    candidates = [
        Path("/opt/spark/work-dir") / filename,
        Path("/home/jovyan/work") / filename,
        Path(__file__).resolve().parent / filename,
    ]
    for candidate in candidates:
        if candidate.exists():
            return f"file://{candidate}"
    raise FileNotFoundError(f"Fichier introuvable: {filename} (chemins testés: {candidates})")


def main():
    parser = argparse.ArgumentParser(description="UrgenceNet.ma - Partie 3 Spark SQL et DataFrames")
    parser.add_argument("--events", default=None, help="Chemin Spark vers urgences_history.jsonl")
    parser.add_argument("--facilities", default=None, help="Chemin Spark vers facilities.json")
    parser.add_argument("--silver-out", default="s3a://lake/silver/urgences_history/", help="Destination Parquet Silver")
    parser.add_argument("--wait-ui", action="store_true", help="Mettre en pause avant spark.stop() pour capture Spark UI")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Partie3-SQL")
        .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    spark.range(1).count()

    print("Spark version:", spark.version)
    print("Master:", spark.sparkContext.master)
    print("AppName:", spark.sparkContext.appName)
    print("defaultParallelism:", spark.sparkContext.defaultParallelism)

    event_schema = T.StructType([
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
    facility_schema = T.StructType([
        T.StructField("facility_id", T.StringType(), False),
        T.StructField("name", T.StringType(), False),
        T.StructField("city", T.StringType(), False),
        T.StructField("hospital_group", T.StringType(), False),
        T.StructField("type", T.StringType(), False),
        T.StructField("beds", T.IntegerType(), False),
        T.StructField("latitude", T.DoubleType(), False),
        T.StructField("longitude", T.DoubleType(), False),
    ])

    events_path = args.events or resolve_input_path("urgences_history.jsonl")
    facilities_path = args.facilities or resolve_input_path("facilities.json")
    print("Events source:", events_path)
    print("Facilities source:", facilities_path)

    events = spark.read.schema(event_schema).json(events_path)
    facilities = spark.read.option("multiLine", "true").schema(facility_schema).json(facilities_path)
    care = events.filter((F.col("status") == "CARE_STARTED") & F.col("wait_minutes").isNotNull())

    t0 = time.perf_counter()
    avg_df = care.groupBy("city").agg(
        F.count("*").alias("prises_en_charge"),
        F.round(F.avg("wait_minutes"), 2).alias("delai_moyen"),
    )
    print("Délai DataFrame:")
    avg_df.orderBy("city").show(truncate=False)
    df_time = round(time.perf_counter() - t0, 3)

    t1 = time.perf_counter()
    care.createOrReplaceTempView("care_events")
    print("Délai SQL:")
    spark.sql(
        "SELECT city, COUNT(*) AS prises_en_charge, ROUND(AVG(wait_minutes), 2) AS delai_moyen "
        "FROM care_events GROUP BY city ORDER BY city"
    ).show(truncate=False)
    sql_time = round(time.perf_counter() - t1, 3)
    print("Temps DataFrame (secondes):", df_time)
    print("Temps SQL (secondes):", sql_time)

    joined = (
        care.alias("e")
        .join(facilities.alias("f"), F.col("e.facility_id") == F.col("f.facility_id"), "inner")
        .select(
            F.col("e.*"),
            F.col("f.name").alias("facility_name"),
            F.col("f.hospital_group"),
            F.col("f.type"),
            F.col("f.beds"),
            F.col("f.latitude"),
            F.col("f.longitude"),
        )
    )
    print("Résultats par type et ville:")
    joined.groupBy("type", "city").agg(
        F.count("*").alias("prises_en_charge"),
        F.round(F.avg("wait_minutes"), 2).alias("delai_moyen"),
    ).orderBy("city", "type").show(100, truncate=False)

    wait_band_udf = F.udf(
        lambda w: "court" if w is not None and w < 15 else ("moyen" if w is not None and w <= 45 else "long"),
        T.StringType(),
    )
    care_band_udf = care.withColumn("wait_band", wait_band_udf(F.col("wait_minutes")))
    care_band_native = care.withColumn(
        "wait_band",
        F.when(F.col("wait_minutes") < 15, "court")
        .when(F.col("wait_minutes") <= 45, "moyen")
        .otherwise("long"),
    )

    t_udf = time.perf_counter()
    print("Comparaison bandes UDF:")
    care_band_udf.groupBy("wait_band").count().orderBy("wait_band").show()
    print("Temps UDF (secondes):", round(time.perf_counter() - t_udf, 3))

    t_native = time.perf_counter()
    print("Comparaison bandes native (when/otherwise):")
    care_band_native.groupBy("wait_band").count().orderBy("wait_band").show()
    print("Temps when/otherwise (secondes):", round(time.perf_counter() - t_native, 3))

    before = events.count()
    cleaned = events.dropDuplicates(["visit_id", "status"])
    after = cleaned.count()
    print("Effectif avant déduplication:", before)
    print("Effectif après déduplication:", after)
    print("Doublons supprimés:", before - after)

    arrived = cleaned.filter(F.col("status") == "ARRIVED").select(
        "visit_id", F.col("event_time").cast("timestamp").alias("arrived_time")
    )
    care_times = cleaned.filter((F.col("status") == "CARE_STARTED") & F.col("wait_minutes").isNotNull()).select(
        "visit_id", F.col("event_time").cast("timestamp").alias("care_time"), "wait_minutes"
    )
    wait_check = (
        arrived.join(care_times, "visit_id")
        .withColumn("computed_wait", F.round((F.unix_timestamp("care_time") - F.unix_timestamp("arrived_time")) / 60.0, 2))
        .withColumn("ecart_minutes", F.round(F.col("computed_wait") - F.col("wait_minutes"), 2))
    )
    print("Vérification des délais calculés (aperçu):")
    wait_check.select("visit_id", "wait_minutes", "computed_wait", "ecart_minutes").orderBy(
        F.abs("ecart_minutes").desc()
    ).show(10, truncate=False)
    print("Résumé des écarts (ARRIVED->CARE_STARTED vs wait_minutes depuis TRIAGED):")
    wait_check.agg(
        F.count("*").alias("nb_passages"),
        F.min("ecart_minutes").alias("ecart_min"),
        F.max("ecart_minutes").alias("ecart_max"),
        F.round(F.avg("ecart_minutes"), 2).alias("ecart_moyen"),
    ).show(truncate=False)

    print("Plan d'exécution de la jointure:")
    joined.explain(True)

    cleaned.write.mode("overwrite").partitionBy("city").parquet(args.silver_out)
    print(f"Parquet écrit dans {args.silver_out}")

    if args.wait_ui:
        input("Appuyez sur Entree apres avoir pris la capture sur http://localhost:4040...")

    spark.stop()


if __name__ == "__main__":
    main()

