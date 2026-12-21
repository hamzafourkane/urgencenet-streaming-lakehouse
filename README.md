# UrgenceNet : du traitement batch au streaming et aux graphes

Pipeline Big Data pour le réseau hospitalier **UrgenceNet.ma** : ingestion, traitement batch RDD (Spark Core) et structuré (Spark SQL / DataFrames) avec stockage Data Lake sur MinIO.

## Explorer les résultats

Le [premier jalon](RAPPORT_JALON1.md) couvre les traitements historiques et le stockage sur MinIO. Le [second jalon](RAPPORT_JALON2.md) détaille le traitement des flux et l’analyse de graphes.

| Indicateurs Gold | Graphe GHT Sud |
| --- | --- |
| ![Sortie Spark des indicateurs](captures/parties_4_5_6/partie5_1_gold_kpi.png) | ![Réseau GHT Sud](captures/partie6_graphe_GHT-Sud.png) |

Pour examiner la reprise du pipeline, comparez [les offsets Kafka](captures/partie5_reprise_offsets.txt) avec [l’historique Gold](captures/partie5_gold_describe_history.txt). Les captures documentent une exécution passée.

## Versions et dépendances

- **Apache Kafka** : `apache/kafka:3.7.0` (mode KRaft sans Zookeeper, topic `urgences` à 3 partitions)
- **Apache Spark** : `apache/spark:3.5.1` (1 Master + 2 Workers, 4 cœurs au total)
- **Jupyter PySpark** : `jupyter/pyspark-notebook:spark-3.5.0`
- **MinIO (S3)** : `bitnamilegacy/minio:latest` + `bitnamilegacy/minio-client:latest`
- **Connecteurs Spark** :
  - `org.apache.hadoop:hadoop-aws:3.3.4`
  - `com.amazonaws:aws-java-sdk-bundle:1.12.262`
  - `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`
  - `io.delta:delta-spark_2.12:3.1.0`
- **Dépendance Python (mode Kafka)** : `kafka-python`

## Structure du projet (Jalon 1)

- `docker-compose.yml` : déploiement de Kafka, MinIO, Spark Master, 2 Workers et Jupyter
- `work/facilities.json` : référentiel des 40 établissements
- `work/producer.py` : générateur d'événements d'urgences (mode fichier JSONL ou Kafka)
- `work/spark_session_check.py` : vérification de la SparkSession et des cœurs (Partie 1)
- `work/partie2_rdd.py` : analyses batch en Spark Core RDD (Partie 2)
- `work/partie3_dataframe.py` : analyses DataFrames/SQL, UDF vs `when/otherwise`, contrôle des délais, déduplication, `explain(True)` et écriture Silver Parquet sur MinIO (Partie 3)

## 1. Démarrer l'infrastructure

```powershell
docker compose up -d
```

Interfaces Web :
- **Spark Master UI** : http://localhost:8080
- **Spark Worker 1 UI** : http://localhost:8081
- **Spark Worker 2 UI** : http://localhost:8082
- **JupyterLab** : http://localhost:8888 (jeton : `urgencenet`)
- **Console MinIO** : http://localhost:9001 (`admin` / `password123`)
- **Spark Application UI** (pendant l'exécution) : http://localhost:4040

## 2. Vérifier le cluster, Kafka et MinIO (Partie 1)

Vérifier la SparkSession connectée au Master (`spark://spark-master:7077`) :

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/spark_session_check.py
```

Vérifier le topic Kafka `urgences` (3 partitions) :

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic urgences
```

## 3. Générer l'historique et alimenter la couche Bronze (Partie 2)

Générer 50 000 événements dans `work/urgences_history.jsonl` :

```powershell
docker exec jupyter-pyspark python /home/jovyan/work/producer.py --mode file --n 50000
```

Copier `urgences_history.jsonl` dans `lake/bronze/history/` sur MinIO (automatique au démarrage si le fichier existe déjà, sinon relancer `minio-init`) :

```powershell
docker compose start minio-init
```

Exécuter le traitement Spark Core RDD :

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/partie2_rdd.py
```

> Pour garder la Spark UI (`http://localhost:4040`) ouverte le temps de faire une capture DAG/Stages, ajouter `--wait-ui` avec `-it`.

## 4. Traitement Spark SQL / DataFrames et couche Silver (Partie 3)

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.1.0 /opt/spark/work-dir/partie3_dataframe.py
```

Vérifier le contenu du Data Lake MinIO (`bronze/history/` et `silver/urgences_history/` partitionné par `city`) :

```powershell
docker compose run --rm --entrypoint /bin/sh minio-init -c "mc alias set local http://minio:9000 admin password123 >/dev/null && mc ls --recursive local/lake/"
```

## 5. Structured Streaming depuis Kafka (Partie 4)

> Sous Git Bash (Windows), préfixer les commandes `docker exec` par `MSYS_NO_PATHCONV=1` pour éviter la conversion des chemins `/opt/...`.

**Terminal 1 — job Spark** (5 requêtes : console brute, Bronze JSON, comptage par ville/priorité, fenêtre + watermark, journal des retards) :

```powershell
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 /opt/spark/work-dir/partie4_streaming.py
```

Options : `--starting-offsets earliest|latest` (défaut `latest`), `--trigger "10 seconds"`, `--duration 600` (arrêt automatique). Ctrl+C arrête proprement les requêtes.

**Terminal 2 — producteur live** (20 événements/s, ~5 % en retard jusqu'à 15 min, ~2 % de doublons) :

```powershell
docker exec jupyter-pyspark pip install kafka-python
docker exec jupyter-pyspark python /home/jovyan/work/producer.py --mode kafka --rate 20
```

`--speed 10` accélère l'horloge des événements (1 s réelle = 10 s d'event_time) : utile pour voir en quelques minutes les fenêtres se fermer et les événements de 15 min de retard rejetés par le watermark (≈ 90 s réelles au lieu de 15 min).

Lignes à repérer dans la sortie du job :
- `Batch: N` : micro-batches successifs (console `append` et `complete`) ;
- `[WATERMARK] batch=… max_event_time=… watermark=… lignes_ignorées_par_watermark=…` : progression du watermark ;
- `[LATE-DROPPED] …` : événement arrivé sous le watermark, ignoré par l'agrégation fenêtrée ;
- `[LATE-ACCEPTED] …` : événement en retard mais encore au-dessus du watermark.

Vérifier la couche Bronze :

```powershell
docker compose run --rm --entrypoint /bin/sh minio-init -c "mc alias set local http://minio:9000 admin password123 >/dev/null && mc ls --recursive local/lake/bronze/urgences_raw/"
```

## 6. Pipeline de production Spark-Kafka (Partie 5)

**Terminal 1 — pipeline** (Silver Parquet, fenêtres tumbling / sliding / session, Gold Delta) :

```powershell
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,io.delta:delta-spark_2.12:3.1.0 /opt/spark/work-dir/partie5_pipeline.py --duration 300
```

Options : `--trigger "60 seconds"` (défaut), `--duration N` (arrêt automatique, 0 = jusqu'à Ctrl+C).

**Terminal 2 — producteur** :

```powershell
docker exec jupyter-pyspark python /home/jovyan/work/producer.py --mode kafka --rate 20 --speed 10
```

**Test de reprise** : laisser le pipeline s'arrêter, garder le producteur actif 2 minutes, puis relancer la même commande. Avant et après la relance :

```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group urgencenet-partie5-silver
```

**Vérification et lecture de Gold** : reprendre la commande du terminal 1 en remplaçant `partie5_pipeline.py --duration 300` par :
- `partie5_verify.py` : preuve « ni perte ni doublon » (pipeline arrêté) ;
- `partie5_gold_read.py` : contenu des tables Gold et `DESCRIBE HISTORY`.

À savoir :
- Ne pas lancer les parties 4 et 5 en même temps : le cluster n'a que 4 cœurs et Docker peut manquer de mémoire.
- `--speed 10` fait avancer `event_time` plus vite que l'horloge réelle. Un producteur relancé juste après repart de l'heure réelle : ses événements peuvent être sous le watermark et donc ignorés. Pour enchaîner les démonstrations, laisser tourner un seul producteur.
- Les checkpoints et les tables vont ensemble : pour repartir de zéro, supprimer à la fois `checkpoints/partie5/`, `silver/urgences_clean/`, `gold/kpi_facility_10min/`, `gold/kpi_priority_sliding/` et `gold/triage_desk_sessions/` (pas `gold/graph_analysis/`, qui appartient à la Partie 6). Sans cela, Delta ignorerait les premiers batches, déjà enregistrés sous les mêmes numéros.

## 7. Analyse de graphes : GraphFrames et GraphX (Partie 6)

Versions : Spark 3.5.1, Scala 2.12.18, GraphX (inclus dans Spark), GraphFrames `0.8.3-spark3.5-s_2.12`, numpy 1.24.4 (installé par le script), NetworkX pour la figure.

```powershell
# 1. Historique dédié aux graphes (ne modifie pas urgences_history.jsonl)
docker exec jupyter-pyspark python /home/jovyan/work/partie6_0_generate_history.py

# 2. Graphe, GraphFrames (PySpark), GraphX (Scala) et comparaison
docker exec spark-master sh /opt/spark/work-dir/partie6_run.sh

# 3. Figure (work/partie6_graphe_GHT-Sud.png)
docker exec jupyter-pyspark pip install networkx
docker exec jupyter-pyspark python /home/jovyan/work/partie6_5_visualize.py --group GHT-Sud
```

| Fichier (`work/`) | Rôle |
|---|---|
| `partie6_0_generate_history.py` | historique avec transferts réalistes et anomalies injectées |
| `partie6_1_build_graph.py` | Bronze → Silver → sommets et arêtes, contrôles de cohérence |
| `partie6_2_graphframes.py` | motifs, degrés, composantes, règles d'alerte et leur évaluation |
| `partie6_3_graphx.scala` | degrés, composantes connexes, PageRank pondéré |
| `partie6_4_compare.py` | comparaison des deux outils, métriques par établissement |
| `partie6_5_visualize.py` | figure du réseau d'un groupe |

Résultats Parquet, séparés par `hospital_group`, dans `lake/gold/graph_analysis/` : `model/`, `data_quality/`, `control/`, `motifs/`, `graphframes/`, `graphx/`, `comparison/`, `facility_metrics/`, `anomalies/`. `rule_evaluation/` porte sur l'ensemble du réseau.

## 8. Publication de test dans Kafka (mode batch historique)

```powershell
docker exec jupyter-pyspark pip install kafka-python
docker exec jupyter-pyspark python /home/jovyan/work/producer.py --mode kafka --n 50000
```
