"""UrgenceNet.ma - Partie 5 : relecture batch des tables Gold Delta + DESCRIBE HISTORY."""
from pyspark.sql import SparkSession, functions as F

LAKE = "s3a://lake"
TABLES = {
    "kpi_facility_10min": f"{LAKE}/gold/kpi_facility_10min/",
    "kpi_priority_sliding": f"{LAKE}/gold/kpi_priority_sliding/",
    "triage_desk_sessions": f"{LAKE}/gold/triage_desk_sessions/",
}


def main():
    spark = (
        SparkSession.builder.appName("UrgenceNet-Partie5-GoldRead")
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
    spark.sparkContext.setLogLevel("WARN")

    kpi = spark.read.format("delta").load(TABLES["kpi_facility_10min"])
    print("=== Gold kpi_facility_10min :", kpi.count(), "lignes,",
          kpi.select("window_start").distinct().count(), "fenêtres de 10 min")
    kpi.orderBy(F.col("window_start").desc(), F.col("nb_passages").desc()).show(15, truncate=False)

    print("=== Synthèse par groupe hospitalier (toutes fenêtres)")
    (kpi.groupBy("hospital_group")
     .agg(F.sum("nb_passages").alias("passages"),
          F.round(F.sum(F.col("delai_attente_moyen") * F.col("nb_prises_en_charge"))
                  / F.sum("nb_prises_en_charge"), 2).alias("delai_moyen_pondere"))
     .orderBy("hospital_group").show(truncate=False))

    print("=== DESCRIBE HISTORY (kpi_facility_10min)")
    spark.sql(f"DESCRIBE HISTORY delta.`{TABLES['kpi_facility_10min']}`") \
        .select("version", "timestamp", "operation", "operationParameters", "operationMetrics") \
        .show(20, truncate=60)

    for name in ("kpi_priority_sliding", "triage_desk_sessions"):
        try:
            df = spark.read.format("delta").load(TABLES[name])
        except Exception as exc:  # noqa: BLE001
            print(f"=== {name} : table absente ({exc.__class__.__name__})")
            continue
        print(f"=== Gold {name} :", df.count(), "lignes")
        order = "taux_prioritaires" if name == "kpi_priority_sliding" else "duree_session_min"
        df.orderBy(F.col(order).desc()).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
