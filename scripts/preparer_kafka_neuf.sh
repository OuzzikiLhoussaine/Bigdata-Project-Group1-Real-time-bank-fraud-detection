#!/usr/bin/env bash
set -euo pipefail

PROJET="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODELE="$PROJET/documentation/exemples/kafka.properties.example"
DATA="$PROJET/data"

BROKER_PORT="${KAFKA_BROKER_PORT:-9092}"
CONTROLEUR_PORT="${KAFKA_CONTROLEUR_PORT:-9093}"

if [[ ! "$BROKER_PORT" =~ ^[1-9][0-9]{0,4}$ ]] ||
   [[ ! "$CONTROLEUR_PORT" =~ ^[1-9][0-9]{0,4}$ ]]; then
  echo "Ports invalides : utiliser des nombres sans zéro initial." >&2
  exit 1
fi

if (( 10#$BROKER_PORT < 1024 || 10#$BROKER_PORT > 65535 ||
      10#$CONTROLEUR_PORT < 1024 || 10#$CONTROLEUR_PORT > 65535 ||
      10#$BROKER_PORT == 10#$CONTROLEUR_PORT )); then
  echo "Ports invalides ou identiques." >&2
  exit 1
fi

if [[ ! -f "$MODELE" || ! -d "$DATA" ]]; then
  echo "Modèle Kafka ou dossier data introuvable." >&2
  exit 1
fi

BASE="$(mktemp -d "$DATA/kafka-instance-XXXXXX")"
export BASE MODELE BROKER_PORT CONTROLEUR_PORT

python3 - <<'PY'
import os
import re
from pathlib import Path

base = Path(os.environ["BASE"])
modele = Path(os.environ["MODELE"])
texte = modele.read_text(encoding="utf-8")

ancien_chemin = "/CHEMIN_ABSOLU_VERS_UN_NOUVEAU_DOSSIER/kafka-logs"
if texte.count(ancien_chemin) != 1:
    raise SystemExit("Chemin modèle absent ou présent plusieurs fois.")

texte = texte.replace(ancien_chemin, str(base / "kafka-logs"))

ports = {
    "9092": os.environ["BROKER_PORT"],
    "9093": os.environ["CONTROLEUR_PORT"],
}

texte, nombre = re.subn(
    r"127\.0\.0\.1:(9092|9093)\b",
    lambda match: "127.0.0.1:" + ports[match.group(1)],
    texte,
)

if nombre != 4:
    raise SystemExit("Nombre inattendu d'adresses dans le modèle.")

destination = base / "kafka.properties"
with destination.open("x", encoding="utf-8") as fichier:
    fichier.write(texte)

print("Dossier créé :", base)
print("Configuration créée :", destination)
print("Logs prévus :", base / "kafka-logs")
print("Aucun formatage ni démarrage effectué.")
PY
