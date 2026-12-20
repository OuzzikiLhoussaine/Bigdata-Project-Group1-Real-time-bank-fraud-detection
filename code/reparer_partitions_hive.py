"""Vérifier ou enregistrer les partitions de la table Hive du projet."""

import argparse

from preparer_donnees import creer_session


TABLE = "fraude_ml.transactions_brutes"
EMPLACEMENT_ATTENDU = (
    "hdfs://localhost:9000/user/hadoop/fraude-ml/historique-brut"
)


def main():
    parser = argparse.ArgumentParser(
        description="Vérifier ou réparer les partitions Hive du projet."
    )
    parser.add_argument(
        "--appliquer",
        action="store_true",
        help="Exécuter MSCK REPAIR TABLE après vérification."
    )
    args = parser.parse_args()

    spark = creer_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        if not spark.catalog.tableExists(TABLE):
            raise SystemExit(f"ARRÊT : table introuvable : {TABLE}")

        description = spark.sql(f"DESCRIBE EXTENDED {TABLE}").collect()
        emplacements = [
            ligne.data_type.strip()
            for ligne in description
            if ligne.col_name.strip().lower() == "location"
            and ligne.data_type
        ]

        if emplacements != [EMPLACEMENT_ATTENDU]:
            raise SystemExit(
                f"ARRÊT : emplacement inattendu : {emplacements}"
            )

        partitions = [
            colonne.name for colonne in spark.catalog.listColumns(TABLE)
            if colonne.isPartition
        ]
        if partitions != ["heure_ingestion"]:
            raise SystemExit(
                f"ARRÊT : colonnes de partition inattendues : {partitions}"
            )

        avant = spark.sql(f"SHOW PARTITIONS {TABLE}").count()
        print(f"Partitions connues avant : {avant}")

        if not args.appliquer:
            print("Vérification seule : aucune réparation demandée.")
            return

        print("Application de MSCK REPAIR TABLE...")
        spark.sql(f"MSCK REPAIR TABLE {TABLE}")
        apres = spark.sql(f"SHOW PARTITIONS {TABLE}").count()
        print(f"Partitions connues après : {apres}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
