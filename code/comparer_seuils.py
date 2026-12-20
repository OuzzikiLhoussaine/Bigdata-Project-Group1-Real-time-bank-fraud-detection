from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import col, sum as spark_sum, when

from preparer_donnees import charger_rejeu, creer_session


PROJET = Path.home() / "projet-fraude-ml"
CHEMIN_MODELE = "hdfs://localhost:9000/home/hadoop/projet-fraude-ml/modeles/regression_logistique_v1"

FIN_ENTRAINEMENT = 172792 * 0.70
FIN_VALIDATION = 172792 * 0.85

SEUILS = [0.01, 0.05, 0.10, 0.20, 0.30, 0.50]


def main():
    spark = creer_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        donnees = charger_rejeu(spark)

        validation = donnees.filter(
            (col("temps") >= FIN_ENTRAINEMENT)
            & (col("temps") < FIN_VALIDATION)
        )

        modele = PipelineModel.load(str(CHEMIN_MODELE))
        predictions = modele.transform(validation).select(
            col("classe"),
            vector_to_array(col("probability"))[1].alias("prob_fraude"),
        )

        calculs = []

        for indice, seuil in enumerate(SEUILS):
            alerte = col("prob_fraude") >= seuil

            calculs.extend([
                spark_sum(
                    when((col("classe") == 1) & alerte, 1).otherwise(0)
                ).alias(f"vp_{indice}"),

                spark_sum(
                    when((col("classe") == 0) & alerte, 1).otherwise(0)
                ).alias(f"fp_{indice}"),

                spark_sum(
                    when((col("classe") == 1) & (~alerte), 1).otherwise(0)
                ).alias(f"fn_{indice}"),
            ])

        resultat = predictions.agg(*calculs).first()

        print("\n===== COMPARAISON SUR LA VALIDATION =====")
        print("Seuil   VP   FP   FN   Précision   Rappel      F1")

        for indice, seuil in enumerate(SEUILS):
            vp = resultat[f"vp_{indice}"]
            fp = resultat[f"fp_{indice}"]
            fn = resultat[f"fn_{indice}"]

            precision = vp / (vp + fp) if vp + fp else 0.0
            rappel = vp / (vp + fn) if vp + fn else 0.0
            f1 = (
                2 * precision * rappel / (precision + rappel)
                if precision + rappel else 0.0
            )

            print(
                f"{seuil:5.2f}  {vp:3d}  {fp:3d}  {fn:3d}  "
                f"{precision:9.4f}  {rappel:8.4f}  {f1:8.4f}"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
