from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when
from pyspark.sql.types import (
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)


TOPIC = "transactions-fraude-ml"
SEUIL = 0.05

MODELE = (
    "hdfs://localhost:9000/home/hadoop/projet-fraude-ml/"
    "modeles/regression_logistique_v1"
)

CHECKPOINT = (
    "hdfs://localhost:9000/user/hadoop/fraude-ml/"
    "checkpoint-scoring-console"
)

VARIABLES = [f"V{i}" for i in range(1, 29)] + ["Amount"]


def main():
    spark = (
        SparkSession.builder
        .appName("ScoringConsoleFraudeML")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Charger le modèle déjà entraîné, sans le modifier.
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
        .load()
    )

    contenus = messages.select(
        col("offset").alias("kafka_offset"),
        from_json(
            col("value").cast("string"), schema
        ).alias("message"),
    )

    # La colonne Class n'est pas sélectionnée pour la prédiction.
    transactions = contenus.select(
        "kafka_offset",
        col("message.rejeu_id").alias("rejeu_id"),
        col("message.transaction_id").alias("transaction_id"),
        *[
            col("message.donnees").getItem(nom).cast("double").alias(nom)
            for nom in VARIABLES
        ],
    )

    predictions = modele.transform(transactions)

    resultats = (
        predictions
        .withColumn(
            "prob_fraude",
            vector_to_array(col("probability"))[1]
        )
        .withColumn(
            "statut",
            when(col("prob_fraude") >= SEUIL, "SUSPECTE")
            .otherwise("NORMALE")
        )
        .select(
            "kafka_offset",
            "rejeu_id",
            "transaction_id",
            "prob_fraude",
            "statut",
        )
    )

    requete = (
        resultats.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 20)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Scoring console démarré. Attente de nouvelles transactions.")

    try:
        requete.awaitTermination()
    finally:
        if requete.isActive:
            requete.stop()
        spark.stop()


if __name__ == "__main__":
    main()
