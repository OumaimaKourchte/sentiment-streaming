
#!/bin/bash
set -euo pipefail

JOB="${1:?Usage: submit.sh <job.py>}"
shift

# Ressources demandées au cluster
case "$JOB" in
  bronze_ingest.py) CORES=1; MEM=768m ;;
  stream_silver.py) CORES=1; MEM=1536m ;;
  train_model.py)   CORES=2; MEM=2g ;;
  *)                CORES=2; MEM=1g ;;
esac

S3="org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
KAFKA="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
HUDI="org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0"
POSTGRES="org.postgresql:postgresql:42.7.3"

case "$JOB" in
  train_model.py)
    PKGS="$S3,$POSTGRES"
    ;;
  bronze_ingest.py)
    PKGS="$S3,$KAFKA"
    ;;
  stream_silver.py)
    PKGS="$S3,$KAFKA,$HUDI"
    ;;
  quality_check.py|wait_for_silver.py|incremental_report.py)
    PKGS="$S3,$HUDI"
    ;;
  gold_aggregate.py|top_words.py)
    PKGS="$S3,$HUDI,$POSTGRES"
    ;;
  *)
    PKGS="$S3,$KAFKA,$HUDI,$POSTGRES"
    ;;
esac

# Configuration MLflow uniquement pour l'entraînement
if [ "$JOB" = "train_model.py" ]; then
  export MLFLOW_TRACKING_URI="${MLFLOW_TRACKING_URI:-http://mlflow:5000}"
fi

exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER:-local[2]}" \
  --conf spark.jars.ivy=/tmp/.ivy \
  --conf spark.cores.max="$CORES" \
  --executor-memory "$MEM" \
  --repositories https://repo.maven.apache.org/maven2 \
  --packages "$PKGS" \
  "/opt/jobs/$JOB" "$@"
