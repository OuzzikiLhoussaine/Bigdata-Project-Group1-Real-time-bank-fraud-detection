from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql.functions import col, sum as spark_sum, when

from preparer_donnees import VARIABLES, charger_rejeu, creer_session


CHEMIN_MODELE = (
    "hdfs://localhost:9000/home/hadoop/projet-fraude-ml/"
    "modeles/regression_logistique_v1"
)

FIN_ENTRAINEMENT = 172792 * 0.70
FIN_VALIDATION = 172792 * 0.85


def main():
    spark = creer_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        jvm = spark.sparkContext._jvm
        chemin = jvm.org.apache.hadoop.fs.Path(CHEMIN_MODELE)
        systeme_fichiers = chemin.getFileSystem(
            spark.sparkContext._jsc.hadoopConfiguration()
        )

        if systeme_fichiers.exists(chemin):
            raise SystemExit(
                f"ARRÊT : le modèle existe déjà à {CHEMIN_MODELE}. "
                "Il ne sera pas remplacé."
            )

        donnees = charger_rejeu(spark)

        entrainement = donnees.filter(
            col("temps") < FIN_ENTRAINEMENT
        )

        validation = donnees.filter(
            (col("temps") >= FIN_ENTRAINEMENT)
            & (col("temps") < FIN_VALIDATION)
        )

        assembleur = VectorAssembler(
            inputCols=VARIABLES,
            outputCol="vecteur_brut",
            handleInvalid="error",
        )

        normaliseur = StandardScaler(
            inputCol="vecteur_brut",
            outputCol="features",
            withStd=True,
            withMean=False,
        )

        regression = LogisticRegression(
            featuresCol="features",
            labelCol="classe",
            maxIter=30,
            regParam=0.001,
            standardization=False,
        )

        pipeline = Pipeline(stages=[
            assembleur,
            normaliseur,
            regression,
        ])

        print("\n===== ENTRAÎNEMENT EN COURS =====", flush=True)
        modele = pipeline.fit(entrainement)

        print("\n===== VALIDATION : SEUIL PAR DÉFAUT 0,5 =====", flush=True)
        predictions = modele.transform(validation)

        resultat = predictions.agg(
            spark_sum(
                when((col("classe") == 1) & (col("prediction") == 1), 1)
                .otherwise(0)
            ).alias("vp"),
            spark_sum(
                when((col("classe") == 0) & (col("prediction") == 1), 1)
                .otherwise(0)
            ).alias("fp"),
            spark_sum(
                when((col("classe") == 0) & (col("prediction") == 0), 1)
                .otherwise(0)
            ).alias("vn"),
            spark_sum(
                when((col("classe") == 1) & (col("prediction") == 0), 1)
                .otherwise(0)
            ).alias("fn"),
        ).first()

        vp, fp, vn, fn = (
            resultat["vp"],
            resultat["fp"],
            resultat["vn"],
            resultat["fn"],
        )

        precision = vp / (vp + fp) if vp + fp else 0.0
        rappel = vp / (vp + fn) if vp + fn else 0.0
        f1 = (
            2 * precision * rappel / (precision + rappel)
            if precision + rappel else 0.0
        )

        print(f"Vrais positifs  : {vp}")
        print(f"Faux positifs   : {fp}")
        print(f"Vrais négatifs  : {vn}")
        print(f"Faux négatifs   : {fn}")
        print(f"Précision fraude : {precision:.4f}")
        print(f"Rappel fraude    : {rappel:.4f}")
        print(f"F1 fraude        : {f1:.4f}")

        evaluateur = BinaryClassificationEvaluator(
            labelCol="classe",
            rawPredictionCol="rawPrediction",
            metricName="areaUnderPR",
        )

        auprc = evaluateur.evaluate(predictions)
        print(f"Aire sous la courbe précision-rappel : {auprc:.4f}")

        print("\n===== ENREGISTREMENT =====", flush=True)
        modele.write().save(str(CHEMIN_MODELE))
        print("Modèle enregistré :", CHEMIN_MODELE)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
