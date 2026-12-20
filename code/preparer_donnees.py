import os
from functools import reduce
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    abs as spark_abs,
    col,
    from_json,
    isnan,
    sum as spark_sum,
    when,
)
from pyspark.sql.types import MapType, StringType, StructField, StructType


REJEU_COMPLET = os.environ.get(
    "FRAUDE_REJEU_ID",
    "97f1a1178ae54ee8972011eaa986e62e",
)

PROJET = Path.home() / "projet-fraude-ml"
METASTORE = PROJET / "data" / "metastore-spark"
WAREHOUSE = (
    "hdfs://localhost:9000/user/hadoop/fraude-ml/hive-warehouse"
)

VARIABLES = [f"V{i}" for i in range(1, 29)] + ["Amount"]


def creer_session():
    if not METASTORE.is_dir():
        raise RuntimeError(f"Metastore introuvable : {METASTORE}")

    return (
        SparkSession.builder
        .appName("PreparationDonneesFraudeML")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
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


def charger_rejeu(spark):
    schema = StructType([
        StructField("rejeu_id", StringType()),
        StructField("transaction_id", StringType()),
        StructField("donnees", MapType(StringType(), StringType())),
    ])

    messages = (
        spark.table("fraude_ml.transactions_brutes")
        .select(from_json(col("message_json"), schema).alias("message"))
        .filter(col("message.rejeu_id") == REJEU_COMPLET)
    )

    return messages.select(
        col("message.transaction_id").alias("transaction_id"),
        col("message.donnees").getItem("Time").cast("double").alias("temps"),
        col("message.donnees").getItem("Class").cast("double").alias("classe"),
        *[
            col("message.donnees").getItem(nom).cast("double").alias(nom)
            for nom in VARIABLES
        ],
    )


def main():
    spark = creer_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        donnees = charger_rejeu(spark)

        controles = [
            col(nom).isNull()
            | isnan(col(nom))
            | (spark_abs(col(nom)) == float("inf"))
            for nom in VARIABLES
        ]

        variable_invalide = reduce(lambda a, b: a | b, controles)

        resume = donnees.agg(
            spark_sum(when(variable_invalide, 1).otherwise(0))
            .alias("lignes_variables_invalides")
        ).first()

        print("\n===== VÉRIFICATION DU REJEU =====")
        print("Transactions :", donnees.count())
        print("Variables d'entrée :", len(VARIABLES))
        print(
            "Lignes avec au moins une variable invalide :",
            resume["lignes_variables_invalides"],
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
