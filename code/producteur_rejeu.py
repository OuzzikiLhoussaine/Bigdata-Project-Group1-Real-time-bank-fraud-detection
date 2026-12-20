import argparse
import csv
import json
import time
import uuid
from pathlib import Path

from kafka import KafkaProducer


PROJET = Path.home() / "projet-fraude-ml"
FICHIER_CSV = PROJET / "creditcard.csv"
TOPIC = "transactions-fraude-ml"
TAILLE_LOT = 500


def confirmer(messages):
    """Attendre la confirmation des messages envoyés au broker."""
    for message in messages:
        message.get(timeout=30)
    messages.clear()


def main():
    parser = argparse.ArgumentParser(
        description="Rejouer le dataset CSV vers Kafka."
    )
    parser.add_argument(
        "--limite",
        type=int,
        default=100,
        help="Nombre de lignes à envoyer ; 0 signifie tout le fichier."
    )
    args = parser.parse_args()

    if args.limite < 0:
        parser.error("--limite doit être positif ou égal à 0")

    rejeu_id = uuid.uuid4().hex
    print(f"Identifiant du rejeu : {rejeu_id}", flush=True)
    print(f"Limite : {args.limite or 'fichier complet'}", flush=True)

    producteur = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        acks="all",
        retries=5,
        linger_ms=10,
    )

    en_attente = []
    envoyees = 0
    debut = time.monotonic()

    try:
        with FICHIER_CSV.open(
            newline="", encoding="utf-8-sig"
        ) as fichier:
            lecteur = csv.DictReader(fichier)

            for numero, ligne in enumerate(lecteur, start=1):
                if args.limite and numero > args.limite:
                    break

                message = {
                    "rejeu_id": rejeu_id,
                    "transaction_id": f"ligne-{numero:06d}",
                    "envoi_timestamp_ms": time.time_ns() // 1_000_000,
                    "donnees": ligne,
                }

                valeur = json.dumps(message).encode("utf-8")
                en_attente.append(
                    producteur.send(TOPIC, value=valeur)
                )
                envoyees += 1

                if len(en_attente) >= TAILLE_LOT:
                    confirmer(en_attente)
                    print(f"Confirmées : {envoyees}", flush=True)

            confirmer(en_attente)

        duree = time.monotonic() - debut
        print(f"\nMessages confirmés : {envoyees}")
        print(f"Durée d'envoi : {duree:.2f} secondes")
        print(f"Identifiant du rejeu : {rejeu_id}")

    finally:
        producteur.close()


if __name__ == "__main__":
    main()
