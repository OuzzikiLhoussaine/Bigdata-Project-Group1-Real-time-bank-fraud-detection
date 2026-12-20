# Guide d’installation du projet de détection de fraude

**Statut : brouillon préparatoire, non validé de bout en bout sur une machine neuve.** Les commandes ci-dessous sont proposées pour une future installation ; elles n’ont pas été exécutées lors de la préparation de ce document. Ne les appliquez pas directement à l’installation active sans vérifier les chemins et les conséquences.

## 1. Périmètre et précautions

Le pipeline testé utilise HDFS pour l’historique, Kafka pour les transactions, Spark pour l’archivage et le scoring, un metastore Spark Derby pour Hive, HBase et Thrift1 pour les alertes, puis Zeppelin pour les visualiser.

- Ne **formatez jamais** un stockage Kafka ou un NameNode HDFS qui contient déjà des données.
- Ne supprimez pas les checkpoints pour reprendre un traitement ; leur suppression peut provoquer un rejeu ou modifier les garanties de reprise.
- Le metastore Derby embarqué ne doit pas être ouvert simultanément par plusieurs processus Spark.
- Les chemins, ports et commandes de ce document correspondent au PC testé ou à des exemples ; adaptez-les avant utilisation.
- Ne publiez pas le dataset, les données d’exécution, les sauvegardes, les identifiants ou les tickets de session.
- Avant chaque action de création ou de formatage, vérifiez que la destination est réellement neuve. Les contrôles proposés ne sont pas des garanties contre les modifications concurrentes.

## 2. Prérequis

Sur le PC testé : Ubuntu, Hadoop 3.3.6, Kafka 3.9.1, PySpark 3.5.0 avec Python 3.11.18, HBase 2.6.7 et Zeppelin 0.12.1 netinst. Le `JAVA_HOME` du terminal de test pointait vers OpenJDK 11 ; le `java` du `PATH` pointait vers Java 17. Vérifiez le Java réellement utilisé par chaque composant.

Prévoir de l’espace pour les logiciels, le dataset, les fichiers HDFS, Kafka, les checkpoints, les dépendances et le modèle. Le PC disposait d’environ 94 Gio libres lors d’un contrôle ; ce n’est pas un minimum établi. L’installation peut nécessiter Internet pour les archives et les dépendances Maven/Python.

Le fichier `requirements.txt` déclare :

```text
pyspark==3.5.0
kafka-python==3.0.13
happybase==1.2.0
pandas==2.2.3
```

Ces dépendances ont été installées dans un venv Python 3.11 isolé sur le PC existant ; les imports, `pip check`, un petit aller-retour Pandas/Spark et les connexions aux services existants ont réussi. Les versions transitives ne sont pas toutes figées. Le connecteur Spark-Kafka a ensuite lu le message attendu sur un broker de test avec ce venv et un répertoire Ivy séparé. L'utilisation éventuelle d'autres caches locaux n'a pas été exclue.

## 3. Code, dataset et environnement Python

Récupérer le dépôt sur la nouvelle machine. Les nouveaux scripts d’installation et ce guide restent à revoir et ne sont pas nécessairement publiés dans les sept commits existants : vérifier leur présence avant de suivre les étapes qui les mentionnent.

Obtenir séparément le dataset prescrit : <https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud>. Le producteur actuel attend `~/projet-fraude-ml/creditcard.csv`. Le fichier ne doit pas être ajouté à Git.

Créer un environnement virtuel **neuf** à un emplacement choisi, installer `requirements.txt`, puis vérifier les versions et `pip check`. Exemple à adapter ; ces commandes n’ont pas été validées sur une autre machine :

```bash
cd ~/projet-fraude-ml
python3.11 -m venv ~/projet-fraude/venv_spark
~/projet-fraude/venv_spark/bin/python -m pip install -r requirements.txt
~/projet-fraude/venv_spark/bin/python -m pip check
```

Ne créez pas ce venv à un emplacement déjà utilisé sans l’avoir vérifié. Pour les traitements PySpark, le driver et les workers doivent utiliser la même version mineure de Python. Sur le PC testé, on peut définir les deux variables vers le Python 3.11 du venv :

```bash
export PYSPARK_PYTHON="$HOME/projet-fraude/venv_spark/bin/python"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
```

Le connecteur nécessaire est `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`. Vérifier la résolution des dépendances Maven et leur compatibilité avec le Spark utilisé. L’installation Python seule ne prouve pas que le connecteur fonctionne.

## 4. Hadoop et HDFS

Installer et configurer Hadoop 3.3.6 avec un Java compatible. Sur le PC testé, `HADOOP_HOME=/opt/hadoop`, `HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop` et `fs.defaultFS=hdfs://localhost:9000`.

Pour une **installation neuve uniquement**, choisir des répertoires neufs pour le NameNode et le DataNode, définir leurs droits, l’adresse HDFS et la réplication. Avant d’initialiser le NameNode, vérifier explicitement les valeurs effectives `dfs.namenode.name.dir` et `dfs.namenode.edits.dir`, et confirmer que les répertoires ne contiennent aucune donnée à conserver. La procédure complète de formatage et de démarrage d’une machine neuve reste à valider ; ne réutilisez pas une commande de formatage de test sans vérification.

Après démarrage, contrôler l’état HDFS et préparer les répertoires nécessaires à l’historique, aux checkpoints, au warehouse et à HBase. Les chemins actuellement codés dans le projet sont sous `/user/hadoop/fraude-ml` ; ils nécessitent une adaptation si l’utilisateur ou l’URI HDFS change.

Une instance isolée avec des ports, données, PID et journaux distincts a été formatée et testée en écriture/lecture sur le PC existant. La réplication de 1 ne fournit pas de copie supplémentaire des blocs. Les scripts locaux de préparation et de vérification HDFS restent expérimentaux ; `initialiser_hdfs_test.sh` est une **simulation**, pas un script de formatage.

## 5. Kafka KRaft

Installer Kafka 3.9.1. L’exemple `documentation/exemples/kafka.properties.example`, s’il est disponible, décrit un nœud local. Choisir des ports libres, des interfaces locales et un **nouveau** dossier de données. Sur le PC existant, le broker principal utilise 9092/9093 et écoute actuellement sur toutes les interfaces : ne supposez pas que sa configuration est limitée à localhost.

Les scripts locaux `scripts/preparer_kafka_neuf.sh` et `scripts/initialiser_kafka_neuf.sh` ont été testés sur des instances isolées. Après une correction du contrôleur, les refus et l'acceptation d'une configuration valide ont été testés avec Kafka simulé ; le script modifié reste à retester avec un formatage réel isolé. Ces scripts restent à revoir avant usage sur une nouvelle machine. La préparation ne formate rien ; l’initialisation formate le stockage neuf. Ne relancez pas une initialisation après une erreur sans examiner l’état du dossier. Une vérification de chemin ne protège pas contre une modification concurrente.

Démarrer le broker avec un répertoire de journaux dédié, puis créer le topic `transactions-fraude-ml` avec une partition et une réplication de 1 si ces choix restent appropriés. Tester l’envoi et la lecture d’un message sur un topic de test. Une réplication de 1 ne fournit pas de redondance. Ne pas employer un script d’arrêt général pouvant viser un autre broker ; arrêter un processus de test au premier plan depuis son propre terminal.

## 6. Archivage, metastore et table Hive

Après configuration de HDFS et Kafka, vérifier les chemins et les variables des scripts `scripts/lancer_archivage.sh` et `code/archivage_streaming.py`. Ils utilisent actuellement le topic `transactions-fraude-ml`, `localhost:9092`, un dossier d’historique HDFS et un checkpoint d’archivage. Le script de lancement ne démarre pas les services.

Le script `code/initialiser_metastore.py` initialise un **nouveau** metastore Derby et refuse un chemin déjà existant. Ses options `--metastore` et `--warehouse` permettent d’adapter les chemins. Un test de création et de réouverture a réussi avec un warehouse local ; le parcours complet avec un warehouse HDFS neuf reste à valider. Ne pas l’exécuter sur le metastore existant.

Le script `code/creer_table_hive.py` crée la table externe `fraude_ml.transactions_brutes`, pointant vers l’historique Parquet. Il exécute `MSCK REPAIR TABLE` pour les partitions déjà présentes. Il tente de créer la table : **ne pas le relancer comme simple rafraîchissement** si elle existe déjà.

Les partitions apparues après création de la table peuvent nécessiter un enregistrement distinct. `MSCK REPAIR TABLE` modifie les métadonnées ; sur un test isolé local, l’ajout d’une partition est devenu visible après réparation. Le script local `code/reparer_partitions_hive.py` vérifie par défaut la table et ses partitions ; `--appliquer` demande la réparation. Son mode vérification a été testé sur le PC existant, tandis que sa branche d’application a seulement été simulée. Vérifier son emplacement attendu et que Derby est libre avant toute utilisation réelle.

## 7. Rejeu complet et entraînement du modèle

Le producteur `code/producteur_rejeu.py` lit le CSV et envoie **100 lignes par défaut** ; `--limite 0` désigne le fichier complet. Il produit un identifiant différent à chaque lancement. Un rejeu complet écrit des données et ne doit être lancé qu’après vérification des destinations et de l’archivage.

Noter l’identifiant affiché et définir `FRAUDE_REJEU_ID` pour les scripts qui l’utilisent. Sans cette variable, `preparer_donnees.py` utilise l’identifiant de l’installation d’origine, ce qui n’est pas adapté à une nouvelle installation.

Vérifier que l’archivage est terminé et que les partitions nécessaires sont visibles dans Hive. Pour le dataset testé, le rejeu complet comportait 284 807 lignes et 284 807 identifiants distincts. Ces comptes ne prouvent pas à eux seuls l’intégrité de chaque valeur. Le contrôle du checkpoint Kafka et le contrôle des lignes visibles dans Hive répondent à des questions différentes.

`code/preparer_donnees.py` contrôle le rejeu ; il ne sauvegarde pas un nouveau jeu préparé. `code/entrainer_modele.py` charge ce rejeu et refuse un chemin de modèle HDFS déjà présent. Ce contrôle n’est pas une protection atomique contre des exécutions concurrentes. Les coupures chronologiques et le chemin du modèle sont codés pour le projet testé ; les revoir avant réutilisation.

L’entraînement affiche des métriques au seuil 0,5. Le seuil 0,05 retenu sur validation est appliqué séparément par le scoring et n’est pas intégré au `PipelineModel`. La procédure complète d’entraînement sur une machine neuve reste à valider.

## 8. HBase et Thrift1

La distribution utilisée sur le PC a été construite localement pour Hadoop 3.3.6 : HBase 2.6.7. La procédure de construction et d’installation complète reste à documenter et à valider sur une machine neuve. Des avertissements de liaisons SLF4J multiples ont été observés ; leur impact doit être examiné dans le nouvel environnement.

Le fichier `config/hbase/hbase-site.xml` testé décrit un mode non distribué, des données HBase sous `hdfs://localhost:9000/user/hadoop/fraude-ml/hbase-data` et un répertoire ZooKeeper local. Adapter les chemins et ne jamais supprimer les données existantes.

Le projet utilise Thrift1 et HappyBase. Un processus Thrift de test a fonctionné avec les arguments `thrift -b 127.0.0.1 -p 19090 -infoport -1 start`, en utilisant la configuration HBase existante. Il a été contrôlé en lecture seule et arrêté séparément. Le code source indique que `-infoport -1` désactive l’interface Web ; vérifier tous les ports effectivement ouverts sur chaque installation.

La table du projet est `fraude_ml_alertes`, avec une famille `info` et une version par cellule. Une table de test distincte a été créée manuellement via HappyBase et vérifiée. Le script local `code/creer_table_hbase.py` vérifie par défaut la présence de la table ; `--creer` demande sa création si elle est absente. Le mode vérification a été testé sur la table existante et les cas de refus/création ont été simulés ; la création réelle par ce script reste à tester sur une installation neuve. Après une erreur, vérifier l’état de la table avant de réessayer.

## 9. Traitements et Zeppelin

Lorsque HDFS, Kafka, HBase, Thrift, la table, le modèle et les checkpoints appropriés sont disponibles, examiner les chemins des scripts `scripts/lancer_archivage.sh` et `scripts/lancer_scoring.sh`. Ils ne démarrent pas les services. Le producteur doit être lancé uniquement lorsque le pipeline est prêt. Sur une première installation, l’historique et le modèle doivent être préparés avant de démarrer le scoring.

Sur le PC testé, Zeppelin 0.12.1 était accessible sur `127.0.0.1:8080`, utilisait un Python de venv configuré et avait la fonction cron activée. La configuration sécurisée d’une installation neuve reste à documenter ; ne copiez pas d’identifiants, de tickets ou de fichiers d’authentification dans Git.

Les copies `documentation/notebooks/recherche-alerte.zpln` et `tableau-de-bord.zpln` ont été importées sous des noms de test distincts dans le Zeppelin existant. La recherche avec une clé absente et une clé présente a fonctionné ; le tableau de bord a affiché des alertes. Les champs cron étaient vides lors du contrôle. Une sauvegarde locale des notes originales a été créée avant le test ; elle peut contenir des données sensibles.

Vérifier les chemins Python, les dépendances, l’interpréteur et les permissions avant tout import sur une nouvelle installation. Ne pas activer automatiquement la planification. La note originale testée était limitée aux 1 000 premières clés ; la copie destinée au dépôt utilise désormais un scan complet avant le tri. Elle a été testée sur les données actuelles et avec 1 001 clés simulées. Son coût en temps et mémoire augmente avec la taille de la table ; des écritures concurrentes peuvent affecter la cohérence du résultat.

## 10. Vérifications finales et limites

Sur une installation neuve, valider séparément puis ensemble :

- versions Java/Python et configuration effective de chaque service ;
- lecture/écriture sur des stockages neufs et ports restreints ;
- topic Kafka et connecteur Spark-Kafka ;
- archivage complet, partitions Hive et sélection du bon rejeu ;
- entraînement, sauvegarde et chargement du modèle ;
- table HBase, Thrift et scoring ;
- import, exécution manuelle et éventuelle planification des notes Zeppelin ;
- reprise contrôlée sans suppression des checkpoints.

Le modèle, le dataset et les données d’exécution ne sont pas fournis par Git. Les écritures HBase en deux étapes ne garantissent pas une sémantique exactement une fois dans tous les cas de panne. Les mesures de latence antérieures sont des observations ponctuelles, pas des garanties de performance.

Avant toute publication, revoir les fichiers réellement suivis par Git et rechercher les secrets et données sensibles. Les sept commits déjà publiés restent en place ; les nouveaux travaux seront éventuellement commités **partie par partie**, après décision de l’utilisateur.
