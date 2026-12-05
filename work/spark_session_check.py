import argparse
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description="Vérification SparkSession UrgenceNet (Partie 1)")
    parser.add_argument("--wait-ui", action="store_true", help="Mettre en pause avant spark.stop() pour inspecter Spark UI")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Positionnement")
        .master("spark://spark-master:7077")
        .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # Déclenche une courte action afin de garantir l'enregistrement complet des exécuteurs.
    check_count = spark.range(10).count()

    print("Spark version:", spark.version)
    print("Master:", sc.master)
    print("AppName:", sc.appName)
    print("defaultParallelism (coeurs disponibles):", sc.defaultParallelism)
    print("Test spark.range(10).count():", check_count)

    if args.wait_ui:
        input("Appuyez sur Entree apres avoir verifie Spark UI sur http://localhost:4040...")

    spark.stop()


if __name__ == "__main__":
    main()
