import csv
import json
import time
import uuid
from pathlib import Path

from kafka import KafkaProducer


PROJET = Path.home() / "projet-fraude-ml"
FICHIER_CSV = PROJET / "creditcard.csv"
TOPIC = "transactions-fraude-ml"
NOMBRE_TEST = 5


def main():
    rejeu_id = uuid.uuid4().hex
    print(f"Identifiant du rejeu : {rejeu_id}")

    producteur = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda valeur: json.dumps(valeur).encode("utf-8"),
        acks="all",
    )

    try:
        with FICHIER_CSV.open(
            newline="", encoding="utf-8-sig"
        ) as fichier:
            lecteur = csv.DictReader(fichier)

            for numero, ligne in enumerate(lecteur, start=1):
                if numero > NOMBRE_TEST:
                    break

                message = {
                    "rejeu_id": rejeu_id,
                    "transaction_id": f"ligne-{numero:06d}",
                    "envoi_timestamp_ms": time.time_ns() // 1_000_000,
                    "donnees": ligne,
                }

                # Attend la confirmation du broker pour ce message.
                resultat = producteur.send(TOPIC, value=message).get(timeout=10)

                print(
                    f"Envoyée : {message['transaction_id']} | "
                    f"partition={resultat.partition} | "
                    f"offset={resultat.offset}"
                )
    finally:
        producteur.close()

    print("Test terminé.")


if __name__ == "__main__":
    main()
