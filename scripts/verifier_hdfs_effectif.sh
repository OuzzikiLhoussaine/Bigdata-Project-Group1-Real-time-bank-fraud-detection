#!/usr/bin/env bash
set -euo pipefail

PROJET="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"

if [ "$#" -ne 1 ]; then
  echo "Usage : $0 DOSSIER_TEST" >&2
  exit 1
fi

BASE="$(cd "$1" && pwd -P)"
CONF="$BASE/conf"

python3 "$PROJET/scripts/verifier_hdfs_test.py" "$1"

if [ -z "${JAVA_HOME:-}" ] || [ ! -x "$JAVA_HOME/bin/java" ]; then
  echo "ARRÊT : JAVA_HOME absent ou invalide." >&2
  exit 1
fi

verifier() {
  local cle="$1" attendu="$2" valeur
  valeur="$(env -i \
    HOME="$HOME" USER="$USER" LOGNAME="$USER" \
    PATH="/usr/bin:/bin" JAVA_HOME="$JAVA_HOME" \
    HADOOP_PID_DIR="$BASE/pids" \
    HADOOP_LOG_DIR="$BASE/journaux" \
    /opt/hadoop/bin/hdfs --config "$CONF" getconf -confKey "$cle")"

  if [ "$valeur" != "$attendu" ]; then
    echo "ARRÊT : valeur inattendue pour $cle : $valeur" >&2
    exit 1
  fi
  echo "$cle : OK"
}

verifier fs.defaultFS "hdfs://127.0.0.1:19000"
verifier hadoop.tmp.dir "$BASE/tmp"
verifier dfs.namenode.name.dir "$BASE/namenode"
verifier dfs.namenode.edits.dir "$BASE/namenode"
verifier dfs.datanode.data.dir "$BASE/datanode"

echo "Contrôles effectifs terminés. Aucun formatage effectué."
