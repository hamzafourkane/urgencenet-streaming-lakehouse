"""UrgenceNet.ma - Partie 6 (étape 1) : Bronze -> Silver -> sommets et arêtes du graphe (Parquet).

Sommets : FACILITY (FAC-...), PATIENT (PAT-...), DEPARTMENT (D-<établissement>-<service>)
Arêtes  : ADMITTED_AT, TREATED_IN, HAS_DEPARTMENT, TRANSFERRED_TO
"""
from pyspark.sql import Window, functions as F

from partie6_common import BRONZE, EVENT_SCHEMA, OUT, SILVER, WORK, build_spark, read_facilities, save


def main():
    spark = build_spark("UrgenceNet-Partie6-Graphe")

    # Bronze (copie brute) -> Silver (typé, dédoublonné)
    spark.read.text(f"file://{WORK}/urgences_history_graph.jsonl").write.mode("overwrite").text(BRONZE)
    raw = spark.read.schema(EVENT_SCHEMA).json(BRONZE)
    clean = raw.dropDuplicates(["visit_id", "status"]).withColumn("event_ts", F.to_timestamp("event_time"))
    clean.write.mode("overwrite").partitionBy("city").parquet(SILVER)
    silver = spark.read.parquet(SILVER).cache()
    n_raw, n_silver = raw.count(), silver.count()
    print(f"Bronze : {n_raw} événements | Silver : {n_silver} | doublons supprimés : {n_raw - n_silver}")

    fac = F.broadcast(read_facilities(spark)).alias("f")
    ev = silver.join(fac.select("facility_id", "hospital_group"), "facility_id").cache()
    dept_id = F.concat(F.lit("D-"), F.col("facility_id"), F.lit("-"), F.col("department"))

    # --- Arêtes ---
    none = F.lit(None).cast("string")
    admitted = ev.filter("status = 'ARRIVED'").select(
        F.col("patient_id").alias("src"), F.col("facility_id").alias("dst"), F.lit("ADMITTED_AT").alias("relationship"),
        "visit_id", "patient_id", "event_ts", "hospital_group")
    treated = ev.filter("status = 'CARE_STARTED'").select(
        F.col("patient_id").alias("src"), dept_id.alias("dst"), F.lit("TREATED_IN").alias("relationship"),
        "visit_id", "patient_id", "event_ts", "hospital_group")
    has_dept = ev.filter(F.col("department").isNotNull()).select(
        F.col("facility_id").alias("src"), dept_id.alias("dst"), F.lit("HAS_DEPARTMENT").alias("relationship"),
        none.alias("visit_id"), none.alias("patient_id"), F.lit(None).cast("timestamp").alias("event_ts"),
        "hospital_group").distinct()
    all_transfers = ev.filter("status = 'TRANSFERRED'").select(
        F.col("facility_id").alias("src"), F.col("transfer_to").alias("dst"),
        F.lit("TRANSFERRED_TO").alias("relationship"), "visit_id", "patient_id", "event_ts", "hospital_group")

    # --- Cohérence des données : contrôlée AVANT le graphe, séparément des règles d'alerte ---
    known = fac.select(F.col("facility_id").alias("dst"), F.lit(True).alias("known"))
    checked = all_transfers.join(known, "dst", "left").withColumn(
        "probleme",
        F.when(F.col("dst").isNull(), "destination absente")
        .when(F.col("known").isNull(), "destination inexistante")
        .when(F.col("src") == F.col("dst"), "transfert vers soi-même")).cache()
    incoherent = checked.filter("probleme is not null").drop("known")
    transfers = checked.filter("probleme is null").select(*all_transfers.columns)
    print(f"Transferts : {checked.count()} | incohérents (exclus du graphe) : {incoherent.count()}")
    incoherent.select("probleme", "visit_id", "src", "dst", "hospital_group").orderBy("probleme").show(20, False)
    save(incoherent, "data_quality")

    edges = admitted.unionByName(treated).unionByName(has_dept).unionByName(transfers).cache()

    # --- Sommets --- (le groupe d'un patient est celui de sa première admission)
    first = Window.partitionBy("patient_id").orderBy("event_ts", "visit_id")
    patients = (ev.filter("status = 'ARRIVED'").withColumn("rn", F.row_number().over(first)).filter("rn = 1")
                .select(F.col("patient_id").alias("id"), F.lit("PATIENT").alias("type"),
                        F.col("patient_id").alias("name"), none.alias("facility_type"), "hospital_group"))
    facilities = fac.select(F.col("facility_id").alias("id"), F.lit("FACILITY").alias("type"), "name",
                            F.col("f.type").alias("facility_type"), "hospital_group")
    departments = has_dept.select(F.col("dst").alias("id"), F.lit("DEPARTMENT").alias("type"),
                                  F.element_at(F.split("dst", "-"), -1).alias("name"),
                                  none.alias("facility_type"), "hospital_group").distinct()
    vertices = patients.unionByName(facilities).unionByName(departments).cache()

    n_v = vertices.count()
    collisions = n_v - vertices.select("id").distinct().count()
    ids = vertices.select("id")
    dangling = (edges.join(ids.withColumnRenamed("id", "src"), "src", "left_anti").count()
                + edges.join(ids.withColumnRenamed("id", "dst"), "dst", "left_anti").count())
    print(f"Sommets : {n_v} | arêtes : {edges.count()} | collisions d'identifiants : {collisions} | "
          f"arêtes sans sommet : {dangling}")
    if collisions or dangling:
        raise SystemExit("Graphe incohérent : arrêt.")

    save(vertices, "model/vertices")
    save(edges, "model/edges")
    spark.stop()


if __name__ == "__main__":
    main()
