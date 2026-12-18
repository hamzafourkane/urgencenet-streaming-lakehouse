"""UrgenceNet.ma - Partie 6 (étape 2) : analyse avec GraphFrames (PySpark).

Contrôles du graphe, motifs (find), degrés, composantes connexes, règles d'alerte et évaluation de ces règles.
"""
import json
import time

from graphframes import GraphFrame
from pyspark.sql import functions as F

from partie6_common import LAKE, OUT, WORK, build_spark, save

# Seuils explicites des règles d'alerte
MIN_TRANSFERS_PER_PATIENT = 4     # R1 : transferts d'un même patient
MIN_GROUP_SHARE = 0.20            # R2 : part des transferts internes du groupe reçue par un établissement
EPISODE_HOURS = 72                # R3 : les deux transferts d'une boucle / chaîne appartiennent au même épisode
HIGH_DEGREE_SIGMAS = 1.5          # degré "très élevé" : > moyenne du groupe + 1,5 écart-type


def main():
    spark = build_spark("UrgenceNet-Partie6-GraphFrames")
    spark.sparkContext.setCheckpointDir(f"{LAKE}/checkpoints/graphframes/")  # requis par connectedComponents

    vertices = spark.read.parquet(f"{OUT}/model/vertices/").cache()
    edges = spark.read.parquet(f"{OUT}/model/edges/").cache()
    graph = GraphFrame(vertices, edges)

    print("\n=== 1. Sommets par groupe et par type")
    graph.vertices.groupBy("hospital_group").pivot("type").count().orderBy("hospital_group").show()
    print("=== 1. Arêtes par groupe et par type")
    graph.edges.groupBy("hospital_group").pivot("relationship").count().orderBy("hospital_group").show()

    # Graphe établissement -> établissement, une arête par transfert
    fac = vertices.filter("type = 'FACILITY'").cache()
    dst_info = F.broadcast(fac.select(F.col("id").alias("dst"), F.col("hospital_group").alias("dst_group"),
                                      F.col("facility_type").alias("dst_type")))
    transfers = (edges.filter("relationship = 'TRANSFERRED_TO'").join(dst_info, "dst")
                 .select("src", "dst", "visit_id", "patient_id", "event_ts", "hospital_group", "dst_group", "dst_type")
                 .cache())

    print("=== 2. Transferts entre groupes (autorisés uniquement vers un CHU)")
    cross = transfers.filter("hospital_group <> dst_group").withColumn("autorise", F.col("dst_type") == "CHU")
    (transfers.withColumn("controle", F.when(F.col("hospital_group") == F.col("dst_group"), "interne au groupe")
                          .when(F.col("dst_type") == "CHU", "entre groupes, vers CHU : autorisé")
                          .otherwise("entre groupes, hors CHU : INTERDIT"))
     .groupBy("hospital_group").pivot("controle").count().na.fill(0).orderBy("hospital_group").show(truncate=False))
    save(cross, "control/cross_group_transfers")

    # --- 3. Motifs ---
    tg = GraphFrame(fac, transfers)
    same_episode = ("e1.patient_id = e2.patient_id AND e1.event_ts < e2.event_ts AND "
                    f"e2.event_ts <= e1.event_ts + INTERVAL {EPISODE_HOURS} HOURS")

    def motif_rows(df):
        return df.select("e1.patient_id", F.col("a.id").alias("a"), F.col("b.id").alias("b"),
                         F.col("e2.dst").alias("c"), F.col("e1.visit_id").alias("visit_1"),
                         F.col("e2.visit_id").alias("visit_2"), F.col("e1.event_ts").alias("transfert_1"),
                         F.col("e2.event_ts").alias("transfert_2"), F.col("a.hospital_group").alias("hospital_group"))

    chains = motif_rows(tg.find("(a)-[e1]->(b); (b)-[e2]->(c)").filter(same_episode).filter("a.id <> c.id")).cache()
    loops = motif_rows(tg.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter(same_episode)).cache()
    print(f"=== 3. Chaînes A -> B -> C d'un même patient : {chains.count()}")
    chains.select("patient_id", "a", "b", "c", "transfert_1", "transfert_2").orderBy("transfert_1").show(8, False)
    print(f"=== 3. Boucles A -> B -> A d'un même patient : {loops.count()}")
    loops.select("patient_id", "a", "b", "c", "transfert_1", "transfert_2").orderBy("transfert_1").show(8, False)
    save(chains, "motifs/chains")
    save(loops, "motifs/loops")

    admissions = GraphFrame(vertices, edges.filter("relationship = 'ADMITTED_AT'").select("src", "dst").distinct())
    pairs = admissions.find("(p)-[e1]->(f1); (p)-[e2]->(f2)").filter("f1.id < f2.id")
    multi = (pairs.select("p.id", "p.hospital_group", F.explode(F.array("f1.id", "f2.id")).alias("f"))
             .groupBy(F.col("id").alias("patient_id"), "hospital_group")
             .agg(F.countDistinct("f").alias("nb_etablissements"), F.sort_array(F.collect_set("f")).alias("etablissements"))
             .cache())
    print(f"=== 3. Patients admis dans plusieurs établissements : {multi.count()}")
    multi.groupBy("nb_etablissements").count().orderBy("nb_etablissements").show()
    save(multi, "motifs/multi_admissions")

    # --- 4. Degrés et composantes, groupe par groupe (transferts internes au groupe) ---
    internal = transfers.filter("hospital_group = dst_group").cache()
    internal.count()
    metrics, timings = None, []
    for (group,) in sorted(fac.select("hospital_group").distinct().collect()):
        gv = fac.filter(F.col("hospital_group") == group).cache()
        ge = internal.filter(F.col("hospital_group") == group).cache()
        gv.count(), ge.count()
        g = GraphFrame(gv, ge)
        t0 = time.perf_counter()
        g.inDegrees.collect(), g.outDegrees.collect()
        t1 = time.perf_counter()
        cc = g.connectedComponents().cache()
        n_comp = cc.select("component").distinct().count()
        t2 = time.perf_counter()
        timings.append((group, round(t1 - t0, 2), round(t2 - t1, 2)))
        names = cc.groupBy("component").agg(F.min("id").alias("composante"))
        m = (gv.select("id", "name", "facility_type", "hospital_group")
             .join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left")
             .na.fill(0, ["inDegree", "outDegree"])
             .join(cc.select("id", "component"), "id").join(names, "component").drop("component"))
        metrics = m if metrics is None else metrics.unionByName(m)
        print(f"{group} : {ge.count()} transferts internes, {n_comp} composante(s) connexe(s)")
    print("=== 4. Temps GraphFrames (s) [groupe, degrés, composantes] :", timings)

    stats = metrics.groupBy("hospital_group").agg(
        F.avg("inDegree").alias("mi"), F.stddev_pop("inDegree").alias("si"),
        F.avg("outDegree").alias("mo"), F.stddev_pop("outDegree").alias("so"), F.sum("inDegree").alias("total"))
    metrics = (metrics.join(F.broadcast(stats), "hospital_group")
               .withColumn("part_recue", F.round(F.col("inDegree") / F.col("total"), 3))
               .withColumn("recoit_beaucoup", F.col("inDegree") > F.col("mi") + HIGH_DEGREE_SIGMAS * F.col("si"))
               .withColumn("envoie_beaucoup", F.col("outDegree") > F.col("mo") + HIGH_DEGREE_SIGMAS * F.col("so"))
               .drop("mi", "si", "mo", "so", "total").cache())
    print("=== 4. Établissements au degré très élevé dans leur groupe")
    metrics.filter("recoit_beaucoup OR envoie_beaucoup").orderBy("hospital_group", F.desc("inDegree")) \
        .drop("composante").show(20, False)
    save(metrics, "graphframes/facility_degrees")

    # --- 5. Règles d'alerte ---
    def alert(df, rule, entity, value, threshold, reason):
        return df.select(F.lit(rule).alias("regle"), F.col(entity).alias("entite"), F.col(value).cast("double").alias("valeur"),
                         F.lit(float(threshold)).alias("seuil"), reason.alias("motif"), "hospital_group")

    patient_group = F.broadcast(vertices.filter("type = 'PATIENT'").select(F.col("id").alias("patient_id"), "hospital_group"))
    r1 = alert(transfers.groupBy("patient_id").agg(F.count("*").alias("n")).filter(F.col("n") >= MIN_TRANSFERS_PER_PATIENT)
               .join(patient_group, "patient_id"), "R1_transferts_repetes", "patient_id", "n", MIN_TRANSFERS_PER_PATIENT,
               F.concat(F.col("n"), F.lit(" transferts pour un même patient")))
    r2 = alert(metrics.filter(F.col("part_recue") >= MIN_GROUP_SHARE), "R2_concentration", "id", "part_recue", MIN_GROUP_SHARE,
               F.concat(F.lit("reçoit "), F.round(F.col("part_recue") * 100, 1), F.lit(" % des transferts du groupe ; type "),
                        F.col("facility_type"),
                        F.when(F.col("facility_type") == "CHU", " (rôle attendu)").otherwise(" (inhabituel)")))
    r3 = alert(loops.groupBy("patient_id", "hospital_group").agg(F.count("*").alias("n"), F.min(F.concat_ws(" > ", "a", "b", "c")).alias("trajet")),
               "R3_boucle", "patient_id", "n", 1, F.concat(F.lit("boucle "), F.col("trajet")))
    r4 = alert(cross.filter("NOT autorise").withColumn("n", F.lit(1)), "R4_inter_groupe_hors_chu", "visit_id", "n", 1,
               F.concat(F.col("src"), F.lit(" ("), F.col("hospital_group"), F.lit(") > "), F.col("dst"), F.lit(" ("),
                        F.col("dst_group"), F.lit(", "), F.col("dst_type"), F.lit(")")))
    alerts = r1.unionByName(r2).unionByName(r3).unionByName(r4).cache()
    print("=== 5. Cas inhabituels par règle et par groupe")
    alerts.groupBy("regle").pivot("hospital_group").count().na.fill(0).orderBy("regle").show(truncate=False)
    alerts.filter("regle <> 'R3_boucle'").orderBy("regle", "entite").show(30, False)
    save(alerts, "anomalies")

    # --- 6. Pertinence des règles : comparaison avec les anomalies injectées par le générateur ---
    with open(f"{WORK}/partie6_ground_truth.json", encoding="utf-8") as handle:
        truth = json.load(handle)
    expected = {
        "R1_transferts_repetes": {x["patient_id"] for x in truth["transferts_repetes"]},
        "R2_concentration": {x["facility_id"] for x in truth["concentration"]},
        "R3_boucle": {x["patient_id"] for x in truth["boucle"]},
        "R4_inter_groupe_hors_chu": {x["visit_id"] for x in truth["inter_groupe_non_chu"]},
    }
    found = {rule: set() for rule in expected}
    for row in alerts.select("regle", "entite").collect():
        found[row.regle].add(row.entite)
    rows = [(rule, len(expected[rule]), len(found[rule]), len(expected[rule] & found[rule]),
             len(found[rule] - expected[rule]), len(expected[rule] - found[rule])) for rule in expected]
    evaluation = spark.createDataFrame(
        rows, "regle string, injectes int, alertes int, corrects int, a_tort int, manques int")
    print("=== 6. Évaluation des règles")
    evaluation.show(truncate=False)
    normal_returns = {x["patient_id"] for x in truth["retours_normaux"]}
    wrong = found["R3_boucle"] - expected["R3_boucle"]
    print(f"R3 : sur {len(wrong)} alertes à tort, {len(wrong & normal_returns)} sont des retours normaux après CHU")
    forms = {x["patient_id"]: x["forme"] for x in truth["boucle"]}
    print("R3 manqués :", sorted(forms[p] for p in expected["R3_boucle"] - found["R3_boucle"]))
    n_by_p = {x["patient_id"]: x["transferts"] for x in truth["transferts_repetes"]}
    print("R1 manqués (nombre de transferts) :", sorted(n_by_p[p] for p in expected["R1_transferts_repetes"] - found["R1_transferts_repetes"]))
    evaluation.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/rule_evaluation/")
    spark.stop()


if __name__ == "__main__":
    main()
