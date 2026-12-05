import argparse
import json
import time
from pathlib import Path
from pyspark import SparkConf, SparkContext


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
    parser = argparse.ArgumentParser(description="UrgenceNet.ma - Partie 2 Spark Core RDD")
    parser.add_argument("--input", default=None, help="Chemin Spark vers urgences_history.jsonl")
    parser.add_argument("--wait-ui", action="store_true", help="Mettre en pause avant sc.stop() pour capture Spark UI")
    args = parser.parse_args()

    conf = (
        SparkConf()
        .setAppName("UrgenceNet-Partie2-RDD")
        .set("spark.scheduler.minRegisteredResourcesRatio", "1.0")
    )
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")

    # Warm-up pour que l'enregistrement des exécuteurs ne fausse pas la mesure de temps RDD.
    sc.parallelize([1]).count()

    print("Spark version:", sc.version)
    print("Master:", sc.master)
    print("AppName:", sc.appName)
    print("defaultParallelism:", sc.defaultParallelism)

    path = args.input or resolve_input_path("urgences_history.jsonl")
    print("Source:", path)

    lines = sc.textFile(path)
    records = lines.map(json.loads)

    care = records.filter(lambda r: r.get("status") == "CARE_STARTED" and r.get("wait_minutes") is not None)
    care_by_city = care.map(lambda r: (r["city"], 1)).reduceByKey(lambda a, b: a + b)
    care_wait = (
        care.map(lambda r: (r["city"], (r["wait_minutes"], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda v: round(v[0] / v[1], 2))
    )

    triaged = records.filter(lambda r: r.get("status") == "TRIAGED" and r.get("priority") is not None)
    priority_counts = triaged.map(lambda r: (r["priority"], 1)).reduceByKey(lambda a, b: a + b)
    facility_counts = care.map(lambda r: (r["facility_id"], 1)).reduceByKey(lambda a, b: a + b)

    started = time.perf_counter()
    print("Prises en charge par ville:", sorted(care_by_city.collect()))
    print("Délai moyen par ville:", sorted(care_wait.collect()))
    print("Répartition par priorité:", sorted(priority_counts.collect()))
    print("Top 5 établissements:", facility_counts.sortBy(lambda kv: (-kv[1], kv[0])).take(5))
    print("Nombre de lignes:", lines.count())
    print("Temps RDD (secondes):", round(time.perf_counter() - started, 3))

    print("\nLINEAGE care_wait (toDebugString):")
    debug_str = care_wait.toDebugString()
    print(debug_str.decode("utf-8") if isinstance(debug_str, bytes) else debug_str)

    print("Transformations (lazy): textFile, map, filter, reduceByKey, mapValues, sortBy")
    print("Actions: collect, take, count")

    if args.wait_ui:
        input("Appuyez sur Entree apres avoir pris la capture sur http://localhost:4040...")

    sc.stop()


if __name__ == "__main__":
    main()
