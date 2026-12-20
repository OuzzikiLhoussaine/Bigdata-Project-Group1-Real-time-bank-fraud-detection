#!/usr/bin/env bash
set -euo pipefail

PROJET="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SPARK_SUBMIT="${SPARK_SUBMIT:-$HOME/projet-fraude/venv_spark/bin/spark-submit}"
PYTHON_SPARK="${PYTHON_SPARK:-$HOME/projet-fraude/venv_spark/bin/python}"

if [[ ! -x "$SPARK_SUBMIT" || ! -x "$PYTHON_SPARK" ]]; then
  echo "Spark ou Python introuvable. Définir SPARK_SUBMIT et PYTHON_SPARK." >&2
  exit 1
fi

export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PYTHON_SPARK"
export PYSPARK_DRIVER_PYTHON="$PYTHON_SPARK"
export PYTHONPATH="$PROJET/python_lib${PYTHONPATH:+:$PYTHONPATH}"

cd "$PROJET"

exec "$SPARK_SUBMIT" \
  --master 'local[2]' \
  --conf spark.ui.enabled=false \
  --conf spark.driver.host=127.0.0.1 \
  --conf spark.driver.bindAddress=127.0.0.1 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  code/archivage_streaming.py
