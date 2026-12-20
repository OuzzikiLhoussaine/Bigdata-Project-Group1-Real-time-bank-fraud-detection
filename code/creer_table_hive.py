from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import get_json_object


PROJET = Path.home() / "projet-fraude-ml"
METASTORE = PROJET / "data" / "metastore-spark"

HDFS_PROJET = "hdfs://localhost:9000/user/hadoop/fraude-ml"
ARCHIVE = f"{HDFS_PROJET}/historique-brut"
WAREHOUSE = f"{HDFS_PROJET}/hive-warehouse"


def main():
    if not METASTORE.is_dir():
        raise SystemExit(
            f"Metastore introuvable : {METASTORE}. "
            "Aucune table créée."
        )

    spark = (
        SparkSession.builder
        .appName("CreationTableHiveFraudeML")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", WAREHOUSE)
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={METASTORE};create=false"
        )
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionDriverName",
            "org.apache.derby.jdbc.EmbeddedDriver"
        )
        .config("spark.hadoop.hive.metastore.uris", "")
        .config(
            "spark.hadoop.hive.metastore.schema.verification",
            "false"
        )
        .enableHiveSupport()
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        spark.sql(f"""
            CREATE DATABASE IF NOT EXISTS fraude_ml
            LOCATION '{WAREHOUSE}/fraude_ml.db'
        """)

        # Pas de remplacement si la table existe déjà.
        spark.sql(f"""
            CREATE EXTERNAL TABLE fraude_ml.transactions_brutes (
                message_json STRING,
                kafka_topic STRING,
                kafka_partition INT,
                kafka_offset BIGINT,
                kafka_timestamp TIMESTAMP
            )
            PARTITIONED BY (heure_ingestion STRING)
            STORED AS PARQUET
            LOCATION '{ARCHIVE}'
        """)

        # Enregistrer les partitions déjà présentes dans HDFS.
        spark.sql("MSCK REPAIR TABLE fraude_ml.transactions_brutes")

        table = spark.table("fraude_ml.transactions_brutes")

        print("\n===== NOMBRE DE MESSAGES DANS LA TABLE =====")
        print(table.count())

        print("\n===== TRANSACTIONS =====")
        table.select(
            "kafka_offset",
            get_json_object(
                "message_json", "$.transaction_id"
            ).alias("transaction_id"),
            "heure_ingestion"
        ).orderBy("kafka_offset").show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
