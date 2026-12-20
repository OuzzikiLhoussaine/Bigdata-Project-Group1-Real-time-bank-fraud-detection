#!/usr/bin/env bash
set -euo pipefail

PROJET="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="$(cd "$PROJET/data" && pwd -P)"
KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka_2.13-3.9.1}"

if [[ $# -ne 1 ]]; then
  echo "Usage : $0 DOSSIER_KAFKA_INSTANCE" >&2
  exit 1
fi

if [[ ! -d "$1" || -L "$1" ]]; then
  echo "ARRÊT : dossier absent ou lien symbolique." >&2
  exit 1
fi

BASE="$(cd "$1" && pwd -P)"
NOM="$(basename "$BASE")"

if [[ "$(dirname "$BASE")" != "$DATA" ]] ||
   [[ ! "$NOM" =~ ^kafka-instance-[A-Za-z0-9]+$ ]]; then
  echo "ARRÊT : dossier hors du périmètre autorisé." >&2
  exit 1
fi

CONFIG="$BASE/kafka.properties"
LOGS="$BASE/kafka-logs"

if [[ ! -f "$CONFIG" || -L "$CONFIG" ]]; then
  echo "ARRÊT : configuration absente ou lien symbolique." >&2
  exit 1
fi

if [[ -e "$LOGS" || -L "$LOGS" ]]; then
  echo "ARRÊT : le dossier de logs existe déjà : $LOGS" >&2
  exit 1
fi

if [[ ! -x "$KAFKA_HOME/bin/kafka-storage.sh" ]]; then
  echo "ARRÊT : kafka-storage.sh introuvable." >&2
  exit 1
fi

export CONFIG LOGS

python3 - <<'PY'
import os
from pathlib import Path

config = Path(os.environ["CONFIG"])
logs = os.environ["LOGS"]
proprietes = {}

cles_autorisees = {
    "process.roles", "node.id", "controller.quorum.voters",
    "controller.listener.names", "listeners", "advertised.listeners",
    "inter.broker.listener.name", "listener.security.protocol.map",
    "log.dirs", "num.partitions", "offsets.topic.replication.factor",
    "transaction.state.log.replication.factor", "transaction.state.log.min.isr",
}

for numero, ligne in enumerate(
    config.read_text(encoding="utf-8").split("\n"), 1
):
    if not ligne or ligne.startswith("#"):
        continue
    if (not ligne.isascii() or chr(92) in ligne or
            any(ord(c) < 32 or ord(c) == 127 for c in ligne)):
        raise SystemExit(f"ARRÊT : caractères interdits à la ligne {numero}.")
    if ligne.count("=") != 1:
        raise SystemExit(f"ARRÊT : syntaxe invalide à la ligne {numero}.")
    cle, valeur = ligne.split("=", 1)
    if cle not in cles_autorisees or not valeur or valeur != valeur.strip():
        raise SystemExit(f"ARRÊT : propriété ou valeur invalide à la ligne {numero}.")
    if cle in proprietes:
        raise SystemExit(f"ARRÊT : propriété en double : {cle}")
    proprietes[cle] = valeur

if set(proprietes) != cles_autorisees:
    raise SystemExit("ARRÊT : propriétés obligatoires manquantes.")

if proprietes.get("log.dirs") != logs:
    raise SystemExit("ARRÊT : log.dirs ne correspond pas au nouveau dossier.")
if "metadata.log.dir" in proprietes:
    raise SystemExit("ARRÊT : metadata.log.dir séparé non autorisé.")

print("Configuration de stockage vérifiée.")
PY

mkdir "$LOGS"
echo "Nouveau dossier de logs créé : $LOGS"

CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"

"$KAFKA_HOME/bin/kafka-storage.sh" format \
  -t "$CLUSTER_ID" \
  -c "$CONFIG"

echo "Stockage neuf initialisé : $LOGS"
echo "Conserver cette configuration pour démarrer ce cluster."
