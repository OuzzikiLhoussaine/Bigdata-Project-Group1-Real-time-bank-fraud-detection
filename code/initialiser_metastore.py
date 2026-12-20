import argparse
from pathlib import Path

from pyspark.sql import SparkSession


PROJET = Path.home() / "projet-fraude-ml"
METASTORE_DEFAUT = PROJET / "data" / "metastore-spark"
WAREHOUSE_DEFAUT = (
    "hdfs://localhost:9000/user/hadoop/fraude-ml/hive-warehouse"
)


def main():
    parser = argparse.ArgumentParser(
        description="Initialiser un nouveau metastore Spark Derby."
    )
    parser.add_argument(
        "--metastore",
        default=str(METASTORE_DEFAUT),
        help="Chemin local du nouveau metastore."
    )
    parser.add_argument(
        "--warehouse",
        default=WAREHOUSE_DEFAUT,
        help="URI de l'entrepôt Spark."
    )
    args = parser.parse_args()

    metastore = Path(args.metastore).expanduser().absolute()

    if metastore.exists() or metastore.is_symlink():
        raise SystemExit(
            f"ARRÊT : le chemin existe déjà : {metastore}. "
            "Aucune initialisation effectuée."
        )

    if not metastore.parent.is_dir():
        raise SystemExit(
            f"ARRÊT : le dossier parent n'existe pas : {metastore.parent}"
        )

    spark = (
        SparkSession.builder
        .appName("InitialisationMetastoreFraudeML")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", args.warehouse)
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={metastore};create=true"
        )
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionDriverName",
            "org.apache.derby.jdbc.EmbeddedDriver"
        )
        .config("spark.hadoop.hive.metastore.uris", "")
        .config("spark.hadoop.hive.metastore.schema.verification", "false")
        .enableHiveSupport()
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")
        spark.sql("SHOW DATABASES").show(truncate=False)
        print("Metastore initialisé :", metastore)
        print("Entrepôt :", args.warehouse)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
