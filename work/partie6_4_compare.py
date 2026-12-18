"""UrgenceNet.ma - Partie 6 (étape 4) : comparaison GraphX / GraphFrames, tableau final et export pour la figure."""
import csv
import os

from pyspark.sql import functions as F

from partie6_common import OUT, WORK, build_spark, save

EXPORT = f"{WORK}/partie6_export"


def export_csv(df, name):
    os.makedirs(EXPORT, exist_ok=True)
    with open(f"{EXPORT}/{name}.csv", "w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(df.columns)
        writer.writerows(df.collect())


def main():
    spark = build_spark("UrgenceNet-Partie6-Comparaison")
    gf = spark.read.parquet(f"{OUT}/graphframes/facility_degrees/")
    gx = spark.read.parquet(f"{OUT}/graphx/facility_metrics/").withColumnRenamed("composante", "composante_gx")

    both = gf.join(gx.drop("hospital_group", "vertex_id", "component_id"), "id", "full").cache()
    cmp = both.select(
        "hospital_group", "id", F.col("inDegree").alias("in_graphframes"), F.col("in_degree").alias("in_graphx"),
        F.col("outDegree").alias("out_graphframes"), F.col("out_degree").alias("out_graphx"),
        (F.col("inDegree").eqNullSafe(F.col("in_degree")) & F.col("outDegree").eqNullSafe(F.col("out_degree"))).alias("degres_egaux"),
        F.col("composante").eqNullSafe(F.col("composante_gx")).alias("composantes_egales"))
    print("=== Comparaison GraphFrames / GraphX")
    cmp.groupBy("hospital_group").agg(
        F.count("*").alias("etablissements"), F.sum(F.col("degres_egaux").cast("int")).alias("degres_identiques"),
        F.sum(F.col("composantes_egales").cast("int")).alias("composantes_identiques")).orderBy("hospital_group").show()
    cmp.filter("hospital_group = 'GHT-Sud'").orderBy(F.desc("in_graphx")).show(truncate=False)
    save(cmp, "comparison")

    final = both.select(
        "hospital_group", "id", "name", "facility_type", F.col("in_degree").alias("recus"), F.col("out_degree").alias("envoyes"),
        "degree", "part_recue", F.round("pagerank", 3).alias("pagerank"), F.round("pagerank_reseau", 3).alias("pagerank_reseau"),
        "composante")
    print("=== Métriques par établissement")
    final.orderBy("hospital_group", F.desc("pagerank")).show(40, truncate=False)
    save(final, "facility_metrics")

    links = (spark.read.parquet(f"{OUT}/model/edges/").filter("relationship = 'TRANSFERRED_TO'")
             .groupBy("hospital_group", "src", "dst").agg(F.count("*").alias("transferts")))
    export_csv(final.orderBy("hospital_group", "id"), "facility_metrics")
    export_csv(links.orderBy("hospital_group", "src", "dst"), "transfer_links")
    spark.stop()


if __name__ == "__main__":
    main()
