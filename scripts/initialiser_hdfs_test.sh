#!/usr/bin/env bash
set -euo pipefail

PROJET="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"

if [ "$#" -ne 1 ]; then
  echo "Usage : $0 DOSSIER_TEST" >&2
  exit 1
fi

BASE="$1"

echo "===== SIMULATION : CONTRÔLES PRÉALABLES ====="
"$PROJET/scripts/verifier_hdfs_effectif.sh" "$BASE"

echo
echo "Simulation terminée : aucun formatage ni démarrage."
