"""Vérifier ou créer la table HBase du projet via Thrift1."""

import argparse

import happybase


def main():
    parser = argparse.ArgumentParser(
        description="Vérifier ou créer la table fraude_ml_alertes."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9090)
    parser.add_argument(
        "--creer", action="store_true",
        help="Créer la table uniquement si elle n'existe pas."
    )
    args = parser.parse_args()

    nom = "fraude_ml_alertes"
    connexion = happybase.Connection(
        host=args.host, port=args.port, timeout=10000, autoconnect=False
    )

    try:
        connexion.open()
        existe = nom.encode("utf-8") in connexion.tables()
        print(f"Table {nom} présente : {existe}")

        if not args.creer:
            print("Vérification seule : aucune création demandée.")
            return

        if existe:
            raise SystemExit("ARRÊT : la table existe déjà ; aucune modification.")

        print("Création de la table et de la famille info...")
        connexion.create_table(nom, {"info": {"max_versions": 1}})
        print("Création demandée. Vérifier la table avant utilisation.")
    finally:
        connexion.close()


if __name__ == "__main__":
    main()
