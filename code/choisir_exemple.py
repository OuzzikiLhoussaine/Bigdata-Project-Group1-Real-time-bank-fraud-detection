from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import col

from preparer_donnees import charger_rejeu, creer_session


MODELE = (
    "hdfs://localhost:9000/home/hadoop/projet-fraude-ml/"
    "modeles/regression_logistique_v1"
)

FIN_VALIDATION = 172792 * 0.85
SEUIL = 0.05


def main():
    spark = creer_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        donnees = charger_rejeu(spark)

        # La classe sert ici à choisir un exemple connu.
        # Elle ne fait pas partie des variables d'entrée du modèle.
        fraudes_test = donnees.filter(
            (col("temps") >= FIN_VALIDATION)
            & (col("classe") == 1)
        )

        modele = PipelineModel.load(MODELE)

        exemples = (
            modele.transform(fraudes_test)
            .withColumn(
                "prob_fraude",
                vector_to_array(col("probability"))[1]
            )
            .filter(col("prob_fraude") >= SEUIL)
            .select("transaction_id", "temps", "prob_fraude")
            .orderBy("temps", "transaction_id")
        )

        print("\n===== EXEMPLES POUR LA DÉMONSTRATION =====")
        exemples.show(3, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
