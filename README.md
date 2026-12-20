# Détection de fraude bancaire — architecture Big Data

Projet de fin de module utilisant Kafka, Spark, HDFS, Hive, HBase et Zeppelin.

Le projet rejoue un jeu de données historique et produit des alertes simulées.
Il ne bloque pas de transactions bancaires réelles.

## Architecture

- CSV → producteur Kafka → topic de transactions.
- Kafka → Spark Structured Streaming → HDFS Parquet → Hive.
- Kafka → Spark MLlib → alertes HBase → tableau de bord Zeppelin.

L'archivage et le scoring utilisent des checkpoints distincts. La clé d'une
alerte HBase combine l'identifiant du rejeu et celui de la transaction.

## Jeu de données

Credit Card Fraud Detection, ULB, disponible sur Kaggle :
https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud

Le CSV n'est pas inclus dans le dépôt. Le fichier vérifié contient 284 807
transactions, dont 492 fraudes. `Class` est la vérité terrain et n'est pas
une variable d'entrée. `Time` est un temps relatif, pas une date réelle.

## Versions et résultats

Versions vérifiées : Hadoop 3.3.6, Kafka 3.9.1, Spark 3.5.0,
HBase 2.6.7 construit pour Hadoop 3.3.6, Zeppelin 0.12.1 et Python 3.11.18.
Les dépendances Python directes figurent dans requirements.txt.

Le modèle est une régression logistique Spark MLlib. Il utilise V1 à V28
et Amount. La séparation est chronologique et le normaliseur est ajusté
uniquement sur l'entraînement.

Le seuil 0,05 a été choisi sur validation puis figé pour le test.
Résultats sur le test : 49 vrais positifs, 17 faux positifs,
53 042 vrais négatifs et 22 faux négatifs. Précision : 0,7424 ;
rappel : 0,6901 ; F1 : 0,7153 ; aire précision-rappel : 0,6077.

Le test contient 71 fraudes. Ces résultats ne garantissent pas une
généralisation à d'autres données.

## Utilisation sur l'installation testée

Les commandes ci-dessous supposent que HDFS, Kafka, HBase et Thrift sont
déjà démarrés et configurés. Les scripts ne démarrent pas ces services.

Dans un terminal, démarrer l'archivage :

    cd ~/projet-fraude-ml
    ./scripts/lancer_archivage.sh

Dans un autre terminal, démarrer le scoring :

    cd ~/projet-fraude-ml
    ./scripts/lancer_scoring.sh

Les deux scripts ont été testés au démarrage séparément. Arrêter chaque
traitement avec Ctrl+C. Ne pas supprimer les checkpoints pour reprendre.

Par défaut, les scripts utilisent l'environnement Python et Spark de
~/projet-fraude/venv_spark. Sur une autre installation, définir les
variables SPARK_SUBMIT et PYTHON_SPARK avant leur lancement.

Le producteur code/producteur_rejeu.py génère un identifiant différent
à chaque rejeu. Pour préparer les données d'un rejeu complet, définir :

    export FRAUDE_REJEU_ID="identifiant_du_rejeu_complet"

Sans cette variable, les scripts de préparation utilisent l'identifiant
du rejeu complet de l'installation d'origine.

Le scoring compare explicitement la probabilité au seuil 0,05. Ce seuil
n'est pas intégré au PipelineModel sauvegardé.

## Tableau de bord et limites

Les copies des notes Zeppelin sont dans documentation/notebooks/. Elles
ont été préparées sans résultats ni planification automatique. Leur import
sur une nouvelle installation reste à tester.

La note originale testée avec un rafraîchissement chaque minute examine
les 1 000 premières clés HBase et peut manquer des alertes récentes.

La copie destinée au dépôt utilise désormais un scan complet avant le tri.
Elle a été testée sur les données actuelles et avec plus de 1 000 clés
simulées. Son temps d'exécution et sa consommation mémoire augmentent avec
la taille de la table ; les écritures concurrentes peuvent aussi affecter
la cohérence du résultat.

Lors d'un test, une alerte a été confirmée dans HBase après 5 130 ms et
observée dans le navigateur après 73 057 ms. Il s'agit d'une seule
observation, pas d'une moyenne ni d'une garantie de performance.

L'installation complète sur une machine neuve reste à documenter et à
tester, notamment l'initialisation du metastore Derby. Certains chemins
HDFS, l'utilisateur hadoop et les adresses correspondent au PC testé.
Le modèle, les checkpoints et le dataset ne sont pas inclus dans Git.

HBase est utilisé en mode autonome et Kafka avec une réplication de 1.
Les écritures HBase en deux étapes ne garantissent pas exactement une
fois dans tous les cas de panne.

Sur le PC testé, Kafka écoute sur toutes les interfaces. Sa configuration
réseau doit être revue avant toute exposition à un réseau non fiable.

## État des livrables

Le README et les scripts sont en cours de finalisation. Le déploiement sur
une machine neuve, le schéma, le rapport et la démonstration finale restent
à compléter.
