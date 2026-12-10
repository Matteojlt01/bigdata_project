#!/bin/bash
# Lance le pipeline Spark (depuis la racine du projet) : bash src/run_spark.sh
# Relancable sans risque : les sorties sont ecrasees (mode overwrite)
#
# Mode choisi : Spark en local dans le pod Jupyter (local[2]).
# Essais en mode Kubernetes abandonnes :
#   1) pods executeurs refuses par le quota : "must specify limits.cpu"
#   2) pods refuses : 1408Mi demandes, quota requests.memory = 1Gi dont 400Mi deja pris par Jupyter
#   3) 1 executeur de 450m + 128m d'overhead : les pods demarrent puis tombent en Error (~16 s), en boucle
# Pour 3,5 Mo de donnees, le mode local suffit (31 s).
set -e
BUCKET=${BUCKET:-user-m-jouault-ece}
mkdir -p evidence/logs
date
spark-submit \
  --master "local[2]" \
  --conf spark.hadoop.fs.s3a.endpoint=https://$AWS_S3_ENDPOINT \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  src/pipeline_spark.py s3a://$BUCKET/bigdata_project 2>&1 | tee evidence/logs/spark_run.txt
