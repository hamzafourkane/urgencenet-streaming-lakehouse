#!/bin/sh
# UrgenceNet.ma - Partie 6 : lance les étapes 1 à 4 dans le conteneur spark-master.
#   docker exec spark-master sh /opt/spark/work-dir/partie6_run.sh
set -e
WORK=/opt/spark/work-dir
MASTER="--master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2"
S3=org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262
GF="--repositories https://repos.spark-packages.org --packages $S3,graphframes:graphframes:0.8.3-spark3.5-s_2.12"

# L'API Python de GraphFrames a besoin de numpy, absent de l'image apache/spark
export PYTHONPATH=/tmp/pylibs
python3 -c "import numpy" 2>/dev/null || python3 -m pip install -q --no-cache-dir --target /tmp/pylibs numpy==1.24.4

echo "##### Etape 1/4 : sommets et arêtes";  /opt/spark/bin/spark-submit $MASTER $GF $WORK/partie6_1_build_graph.py
echo "##### Etape 2/4 : GraphFrames";        /opt/spark/bin/spark-submit $MASTER $GF $WORK/partie6_2_graphframes.py
echo "##### Etape 3/4 : GraphX (Scala)"
/opt/spark/bin/spark-shell $MASTER --packages $S3 --conf spark.sql.shuffle.partitions=8 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.access.key=admin \
  --conf spark.hadoop.fs.s3a.secret.key=password123 --conf spark.hadoop.fs.s3a.path.style.access=true \
  -i $WORK/partie6_3_graphx.scala
echo "##### Etape 4/4 : comparaison";        /opt/spark/bin/spark-submit $MASTER $GF $WORK/partie6_4_compare.py
echo "##### PARTIE 6 TERMINEE"
