# UrgenceNet.ma — Pipeline Big Data (Jalon 1)

Pipeline Big Data pour le réseau hospitalier **UrgenceNet.ma** : ingestion, traitement batch RDD (Spark Core) et structuré (Spark SQL / DataFrames) avec stockage Data Lake sur MinIO.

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

## 5. Publication de test dans Kafka

```powershell
docker exec jupyter-pyspark pip install kafka-python
docker exec jupyter-pyspark python /home/jovyan/work/producer.py --mode kafka --n 50000
```
