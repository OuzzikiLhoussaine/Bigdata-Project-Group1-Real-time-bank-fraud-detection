from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import col, sum as spark_sum, when

from preparer_donnees import charger_rejeu, creer_session


CHEMIN_MODELE = (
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

        # Dernière période, non utilisée pour choisir le seuil.
        test = donnees.filter(col("temps") >= FIN_VALIDATION)

        modele = PipelineModel.load(CHEMIN_MODELE)
        predictions = modele.transform(test)

        resultats = predictions.withColumn(
            "alerte",
            vector_to_array(col("probability"))[1] >= SEUIL
        )

        comptes = resultats.agg(
            spark_sum(
                when((col("classe") == 1) & col("alerte"), 1)
                .otherwise(0)
            ).alias("vp"),
            spark_sum(
                when((col("classe") == 0) & col("alerte"), 1)
                .otherwise(0)
            ).alias("fp"),
            spark_sum(
                when((col("classe") == 0) & (~col("alerte")), 1)
                .otherwise(0)
            ).alias("vn"),
            spark_sum(
                when((col("classe") == 1) & (~col("alerte")), 1)
                .otherwise(0)
            ).alias("fn"),
        ).first()

        vp = comptes["vp"]
        fp = comptes["fp"]
        vn = comptes["vn"]
        fn = comptes["fn"]

        precision = vp / (vp + fp) if vp + fp else 0.0
        rappel = vp / (vp + fn) if vp + fn else 0.0
        f1 = (
            2 * precision * rappel / (precision + rappel)
            if precision + rappel else 0.0
        )

        evaluateur = BinaryClassificationEvaluator(
            labelCol="classe",
            rawPredictionCol="rawPrediction",
            metricName="areaUnderPR",
        )

        auprc = evaluateur.evaluate(predictions)

        print("\n===== ÉVALUATION SUR LE TEST =====")
        print(f"Seuil retenu : {SEUIL}")
        print(f"Vrais positifs : {vp}")
        print(f"Faux positifs  : {fp}")
        print(f"Vrais négatifs : {vn}")
        print(f"Faux négatifs  : {fn}")
        print(f"Précision fraude : {precision:.4f}")
        print(f"Rappel fraude    : {rappel:.4f}")
        print(f"F1 fraude        : {f1:.4f}")
        print(f"Aire précision-rappel : {auprc:.4f}")
        print(f"Total évalué : {vp + fp + vn + fn}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
