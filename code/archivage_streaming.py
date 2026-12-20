from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format


KAFKA_TOPIC = "transactions-fraude-ml"

DOSSIER_BRUT = (
    "hdfs://localhost:9000/user/hadoop/fraude-ml/"
    "historique-brut"
)

CHECKPOINT = (
    "hdfs://localhost:9000/user/hadoop/fraude-ml/"
    "checkpoint-archivage"
)


def main():
    spark = (
        SparkSession.builder
        .appName("ArchivageTransactionsFraudeML")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Lecture du topic Kafka en streaming.
    messages = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Conservation du message brut et des métadonnées Kafka.
    historique = messages.select(
        col("value").cast("string").alias("message_json"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        date_format(
            col("timestamp"),
            "yyyy-MM-dd-HH"
        ).alias("heure_ingestion"),
    )

    # Écriture en Parquet, partitionnée par heure.
    requete = (
        historique.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", DOSSIER_BRUT)
        .option("checkpointLocation", CHECKPOINT)
        .partitionBy("heure_ingestion")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Archivage démarré. Arrêter avec Ctrl+C.")

    try:
        requete.awaitTermination()
    finally:
        if requete.isActive:
            requete.stop()
        spark.stop()


if __name__ == "__main__":
    main()
