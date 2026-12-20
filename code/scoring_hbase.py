import math
import time
from functools import reduce

import happybase
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    abs as spark_abs,
    col,
    from_json,
    isnan,
)
from pyspark.sql.types import (
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)


TOPIC = "transactions-fraude-ml"
TABLE_HBASE = "fraude_ml_alertes"
SEUIL = 0.05

MODELE = (
    "hdfs://localhost:9000/home/hadoop/projet-fraude-ml/"
    "modeles/regression_logistique_v1"
)

CHECKPOINT = (
    "hdfs://localhost:9000/user/hadoop/fraude-ml/"
    "checkpoint-scoring-hbase"
)

VARIABLES = [f"V{i}" for i in range(1, 29)] + ["Amount"]


def main():
    spark = (
        SparkSession.builder
        .appName("ScoringHBaseFraudeML")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    modele = PipelineModel.load(MODELE)

    schema = StructType([
        StructField("rejeu_id", StringType()),
        StructField("transaction_id", StringType()),
        StructField("envoi_timestamp_ms", LongType()),
        StructField("donnees", MapType(StringType(), StringType())),
    ])

    messages = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 500)
        .load()
    )

    contenus = messages.select(
        col("offset").alias("kafka_offset"),
        from_json(
            col("value").cast("string"), schema
        ).alias("message"),
    )

    # Class n'est pas sélectionnée comme entrée du modèle.
    transactions = contenus.select(
        "kafka_offset",
        col("message.rejeu_id").alias("rejeu_id"),
        col("message.transaction_id").alias("transaction_id"),
        col("message.envoi_timestamp_ms").alias("envoi_timestamp_ms"),
        *[
            col("message.donnees").getItem(nom).cast("double").alias(nom)
            for nom in VARIABLES
        ],
    )

    def ecrire_lot(lot, batch_id):
        print(f"\nTraitement du lot {batch_id}", flush=True)

        controles = [
            col("rejeu_id").isNull()
            | (~col("rejeu_id").rlike("^[0-9a-f]{32}$")),

            col("transaction_id").isNull()
            | (~col("transaction_id").rlike("^ligne-[0-9]{6,}$")),

            col("envoi_timestamp_ms").isNull()
            | (col("envoi_timestamp_ms") <= 0),
        ]

        for nom in VARIABLES:
            controles.append(
                col(nom).isNull()
                | isnan(col(nom))
                | (spark_abs(col(nom)) == float("inf"))
            )

        invalide = reduce(lambda a, b: a | b, controles)

        # Arrêter le lot plutôt que d'ignorer silencieusement
        # un message invalide.
        if lot.filter(invalide).limit(1).count() > 0:
            raise ValueError(
                "Message invalide détecté. "
                "Le lot n'a pas été validé par le checkpoint."
            )

        alertes = (
            modele.transform(lot)
            .withColumn(
                "prob_fraude",
                vector_to_array(col("probability"))[1]
            )
            .filter(col("prob_fraude") >= SEUIL)
            .select(
                "rejeu_id",
                "transaction_id",
                "kafka_offset",
                "envoi_timestamp_ms",
                "prob_fraude",
            )
        )

        connexion = None
        nombre_alertes = 0

        try:
            for ligne in alertes.toLocalIterator():
                score = float(ligne.prob_fraude)

                if not math.isfinite(score):
                    raise ValueError("Probabilité non finie.")

                if connexion is None:
                    connexion = happybase.Connection(
                        host="127.0.0.1",
                        port=9090,
                        timeout=10000,
                    )
                    table = connexion.table(TABLE_HBASE)

                cle = (
                    f"{ligne.rejeu_id}#{ligne.transaction_id}"
                ).encode("utf-8")

                envoi_ms = int(ligne.envoi_timestamp_ms)
                debut_ecriture_ms = time.time_ns() // 1_000_000

                # Première écriture : les informations de l'alerte.
                table.put(cle, {
                    b"info:type": b"alerte_modele",
                    b"info:etat": b"EN_COURS",
                    b"info:statut": b"SUSPECTE",
                    b"info:rejeu_id": ligne.rejeu_id.encode(),
                    b"info:transaction_id": ligne.transaction_id.encode(),
                    b"info:kafka_offset": str(ligne.kafka_offset).encode(),
                    b"info:prob_fraude": repr(score).encode(),
                    b"info:seuil": str(SEUIL).encode(),
                    b"info:modele": b"regression_logistique_v1",
                    b"info:envoi_timestamp_ms": str(envoi_ms).encode(),
                    b"info:debut_ecriture_ms": str(debut_ecriture_ms).encode(),
                })

                # Instant observé après confirmation du premier put.
                confirmation_ms = time.time_ns() // 1_000_000
                latence_ms = confirmation_ms - envoi_ms
                horloge_valide = latence_ms >= 0

                # Seconde écriture : mesure et état final.
                table.put(cle, {
                    b"info:etat": b"CONFIRMEE",
                    b"info:confirmation_hbase_ms": str(confirmation_ms).encode(),
                    b"info:latence_hbase_ms": str(latence_ms).encode(),
                    b"info:latence_valide": str(horloge_valide).lower().encode(),
                })

                nombre_alertes += 1

                print(
                    f"Alerte confirmée : {cle.decode()} | "
                    f"score={score:.6f} | "
                    f"latence={latence_ms} ms",
                    flush=True,
                )

        finally:
            if connexion is not None:
                connexion.close()

        print(
            f"Lot {batch_id} terminé : {nombre_alertes} alerte(s).",
            flush=True,
        )

    requete = (
        transactions.writeStream
        .foreachBatch(ecrire_lot)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="2 seconds")
        .start()
    )

    print("Scoring HBase démarré. Attente de nouvelles transactions.")

    try:
        requete.awaitTermination()
    finally:
        if requete.isActive:
            requete.stop()
        spark.stop()


if __name__ == "__main__":
    main()
