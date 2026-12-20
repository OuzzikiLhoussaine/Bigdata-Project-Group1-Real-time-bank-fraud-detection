# Installation du projet

Ce guide est en cours de construction. Les étapes n'ont pas encore été
validées de bout en bout sur une machine neuve.

## Metastore Spark Derby

Le projet utilise un metastore Derby local, séparé des autres installations.
Sur le PC testé, son emplacement est :

    ~/projet-fraude-ml/data/metastore-spark

Le script code/initialiser_metastore.py initialise un nouveau metastore.
Il refuse de continuer si le chemin indiqué existe déjà. Ne pas supprimer
un metastore existant pour exécuter ce script.

Conditions préalables :

- utiliser un environnement Python contenant PySpark 3.5.0 ;
- créer le dossier parent du metastore avant l'initialisation ;
- s'assurer que l'entrepôt configuré est accessible ;
- ne pas lancer plusieurs initialisations simultanément ;
- ne pas utiliser simultanément le même metastore Derby depuis plusieurs
  processus Spark.

Sur une installation neuve seulement, après configuration de HDFS et de
l'environnement Python, la commande prévue sur le PC de test est :

    cd ~/projet-fraude-ml
    ~/projet-fraude/venv_spark/bin/python code/initialiser_metastore.py

Adapter le chemin du Python à la nouvelle machine. Les chemins par défaut
du metastore et de l'entrepôt correspondent aussi au PC testé ; examiner
et adapter ces valeurs avant toute initialisation. Le script accepte
--metastore et --warehouse pour utiliser d'autres chemins.

Un test a été réalisé avec un nouveau metastore et un entrepôt local
file:// : création, refus de réinitialisation et réouverture réussis.
Le parcours complet avec un entrepôt HDFS sur une machine neuve reste à
tester.

La création de la table externe Hive est une étape distincte. Le script
code/creer_table_hive.py suppose que le metastore existe déjà et n'est
pas conçu pour remplacer une table existante.

## Kafka KRaft

La version utilisée sur le PC testé est Kafka 3.9.1. La distribution se
trouve actuellement dans ~/kafka_2.13-3.9.1.

Un exemple de configuration figure dans :
documentation/exemples/kafka.properties.example

Il utilise un seul nœud, une réplication de 1 et des interfaces locales.
Avant utilisation, le chemin log.dirs doit être remplacé par un nouveau
dossier dédié à la nouvelle installation.

Attention : le formatage KRaft est réservé à un stockage neuf. Ne jamais
reformater le dossier de données d'un Kafka existant.

Une variante isolée de l'exemple a été testée sur les ports 19092 et
19093, d'abord manuellement, puis avec les scripts
scripts/preparer_kafka_neuf.sh et scripts/initialiser_kafka_neuf.sh.
Un broker de test a démarré, puis un message a été envoyé et relu sur un
topic dédié. Il a été arrêté sans arrêter le broker principal.

Les scripts ont également refusé un dossier hors périmètre et un dossier
de logs existant. Après correction du découpage des lignes, des refus et
une configuration valide ont été vérifiés avec Kafka simulé ; le script
modifié reste à retester avec un formatage réel isolé. Ils restent à revoir et à documenter avant utilisation
sur une nouvelle installation. En cas d'échec de l'initialisation,
examiner le dossier créé avant toute nouvelle tentative.

Sur le PC initial, le Kafka du projet utilise les ports 9092 et 9093.
Sa configuration actuelle écoute sur toutes les interfaces ; l'exemple
proposé est limité à 127.0.0.1. L'exemple complet avec ses ports par
défaut reste à valider dans une installation neuve.

### Préparation d'une instance Kafka locale

Procédure provisoire pour un seul nœud local :

1. Vérifier que Python 3, Java et Kafka 3.9.1 sont disponibles, que le
   dossier data existe et que les ports choisis sont libres.
2. Lancer scripts/preparer_kafka_neuf.sh. Par défaut, il prépare les ports
   9092 et 9093 ; on peut choisir d'autres ports avec les variables
   KAFKA_BROKER_PORT et KAFKA_CONTROLEUR_PORT.
3. Noter le dossier kafka-instance-* affiché. Vérifier sa configuration
   kafka.properties et confirmer que son dossier kafka-logs est absent.
4. Pour un stockage neuf uniquement, lancer
   scripts/initialiser_kafka_neuf.sh DOSSIER_INSTANCE. Ce script formate
   le nouveau stockage mais ne démarre pas le broker.
5. Démarrer Kafka au premier plan avec la configuration de cette instance
   et définir LOG_DIR vers un dossier de journaux propre à cette instance.
   Vérifier l'envoi et la lecture d'un message sur les ports choisis.
6. Pour arrêter cette instance, utiliser Ctrl+C dans son propre terminal.
   Ne pas utiliser un script d'arrêt général qui pourrait viser un autre
   broker. Vérifier ensuite que les ports attendus sont fermés.

Ne jamais reformater un stockage existant. En cas d'échec, ne pas relancer
l'initialisation sans examiner le dossier créé. Les scripts ne réservent
pas les ports et ne protègent pas contre des modifications concurrentes
des fichiers. Une installation complète sur une machine neuve et les ports
par défaut restent à valider.

## Versions observées sur le PC de test

- Kafka : 3.9.1, installé dans ~/kafka_2.13-3.9.1.
- Python système : 3.14.4.
- Environnement Spark : ~/projet-fraude/venv_spark, avec Python 3.11.18
  et PySpark 3.5.0.
- Java dans le PATH : OpenJDK 17.0.21.1.
- JAVA_HOME dans le terminal contrôlé : /usr/lib/jvm/java-11-openjdk-amd64,
  avec OpenJDK 11.0.33.1.

Le script de lancement Kafka vérifié utilise JAVA_HOME/bin/java lorsque
JAVA_HOME est défini ; sinon, il utilise java du PATH. Vérifier cet
environnement dans chaque terminal de lancement. Ces observations ne
constituent pas une validation complète sur une installation neuve.

## Hadoop et Spark observés sur le PC de test

- Hadoop 3.3.6 : HADOOP_HOME=/opt/hadoop.
- Adresse HDFS configurée : hdfs://localhost:9000.
- PySpark 3.5.0 installé dans l'environnement virtuel Python 3.11.18
  situé dans ~/projet-fraude/venv_spark.
- SPARK_HOME n'était pas défini dans le terminal contrôlé.

Le rapport HDFS consulté répondait et ne signalait aucun bloc manquant
ou corrompu dans l'extrait vérifié. Ces valeurs décrivent le PC de test ;
elles ne remplacent pas une procédure d'installation neuve validée.

## Configuration HDFS observée

Sur le PC de test, HADOOP_CONF_DIR vaut /opt/hadoop/etc/hadoop :

- fs.defaultFS : hdfs://localhost:9000
- dfs.replication : 1
- dfs.namenode.name.dir : /opt/hadoop/data/namenode
- dfs.datanode.data.dir : /opt/hadoop/data/datanode

Une réplication de 1 ne fournit pas de copie supplémentaire des blocs.
Les chemins et les droits sont à adapter sur une nouvelle machine. Ne
jamais formater un NameNode existant ni supprimer ses données. Un
formatage isolé a été testé ; la procédure complète pour une installation
neuve reste à préparer et à valider.

### Test HDFS isolé

Un HDFS de test a été préparé séparément sous data/test-hdfs-eepxd7yg,
avec un NameNode sur 127.0.0.1:19000 et un DataNode sur des ports dédiés.
Son stockage neuf a été formaté, puis un fichier a été écrit et relu.
Les deux processus de test ont ensuite été arrêtés ; le port 9000 du
NameNode principal est resté ouvert.

Point important : une configuration HDFS séparée ne suffit pas à isoler
les fichiers PID et les journaux des scripts Hadoop. Pour ce test,
HADOOP_PID_DIR et HADOOP_LOG_DIR ont été définis vers des dossiers dédiés
à chaque commande de lancement. Une première tentative sans ces variables
a été refusée à cause du PID du NameNode principal.

Ne jamais supprimer le PID d'un service actif ni reformater son stockage.
Ce test ponctuel ne constitue pas encore une procédure automatisée ou
une installation complète validée sur une machine neuve.

### Script de préparation HDFS de test

La commande suivante crée un nouveau dossier de test sous data :

    python3 scripts/preparer_hdfs_test.py

Elle prépare les fichiers de configuration et des dossiers séparés pour
les PID et les journaux. Elle ne formate aucun stockage et ne démarre
aucun service.

Les ports sont fixes : 19000, 19870, 19866, 19864 et 19867. Vérifier
qu'ils sont libres avant tout démarrage. Pour chaque commande de test,
utiliser explicitement le dossier conf affiché et définir HADOOP_PID_DIR
et HADOOP_LOG_DIR vers les dossiers pids et journaux de cette instance.

La configuration générée a été vérifiée, mais l'instance issue du script
n'a pas été formatée ni démarrée. Un test manuel équivalent a réussi.

### Contrôles HDFS avant initialisation

Deux scripts locaux préparent les vérifications d'une instance de test :

- scripts/verifier_hdfs_test.py vérifie le périmètre du dossier, les
  fichiers de configuration attendus et l'absence des stockages.
- scripts/verifier_hdfs_effectif.sh appelle ce contrôleur puis compare
  certaines valeurs effectivement lues par Hadoop dans un environnement
  minimal, avec des dossiers PID et journaux dédiés.

Les contrôles ont accepté une instance neuve et refusé le stockage
principal, une instance déjà utilisée et une configuration modifiée.
Ils ne formatent aucun stockage et ne démarrent aucun service.

Ces contrôles ne constituent pas une garantie générale : ils ne vérifient
pas tous les paramètres ni les ports, et les fichiers pourraient changer
entre la vérification et une action ultérieure. L'initialisation
automatisée reste à préparer et à tester.

### Simulation d'initialisation HDFS

Le script scripts/initialiser_hdfs_test.sh est actuellement une
simulation. Il exécute les contrôles préalables sur un dossier de test,
mais ne contient aucune commande de formatage ni de démarrage.

La simulation a accepté une instance neuve et refusé une instance déjà
utilisée ainsi que le stockage HDFS principal.

Les contrôles supposent un environnement local de confiance : ils ne
protègent pas contre une modification concurrente des fichiers. Le
formatage manuel d'un HDFS isolé a été testé séparément ; aucune
initialisation automatisée n'est encore validée.

## HBase et Thrift : observations

Sur le PC de test, la distribution HBase consultée est la version 2.6.7,
construite localement pour l'environnement Hadoop 3.3.6. Sa configuration
est dans config/hbase.

Le fichier hbase-site.xml indique un mode non distribué, un stockage HBase
dans hdfs://localhost:9000/user/hadoop/fraude-ml/hbase-data et un dossier
ZooKeeper local sous data/zookeeper-hbase. Ces chemins sont à adapter sur
une nouvelle machine ; ne pas supprimer les données existantes.

Lors du contrôle, les ports locaux 16000, 16020, 2181 et 9090 écoutaient.
La présence d'un port ouvert ne suffit pas à vérifier le fonctionnement
du service. La commande de version HBase affichait plusieurs liaisons
SLF4J ; leur présence mérite d'être examinée lors d'une installation neuve.

La procédure complète d'installation, de création de la table et de
vérification de Thrift reste à documenter et à tester sur une machine
neuve.

### Vérification HappyBase et Thrift

Sur le PC de test, HappyBase 1.2.0 et thriftpy2 0.7.3 ont été importés
avec le Python du venv Spark en ajoutant ~/projet-fraude-ml/python_lib
à PYTHONPATH. Ce dossier contient des bibliothèques locales et reste hors
du dépôt.

Une connexion HappyBase vers 127.0.0.1:9090 a réussi. La table
fraude_ml_alertes était visible et possédait la famille de colonnes info.
Ces contrôles étaient en lecture seule.

Le processus écoutant sur le port 9090 était HBase ThriftServer. Les
arguments observés comprenaient -b 127.0.0.1 -p 9090 start. Lors du
contrôle, c'était son seul port TCP en écoute et il était limité à
127.0.0.1. Ces observations sont ponctuelles et ne reconstituent pas
nécessairement sa commande de lancement complète ni son environnement.

Le lanceur HBase associe la sous-commande thrift à Thrift1. Dans le code
source vérifié, -b définit l'adresse d'écoute et -p le port. L'éventuelle
interface Web possède un réglage distinct et doit être vérifiée aussi.

L'installation des dépendances sur une machine neuve, le démarrage de
Thrift et la création de la table restent à documenter et à valider.

### Test d'un second serveur Thrift

Un second processus Thrift1 a été testé au premier plan avec la
configuration HBase existante et des dossiers PID et journaux séparés.
Les arguments utilisés étaient :

    thrift -b 127.0.0.1 -p 19090 -infoport -1 start

Le code source indique que -infoport -1 désactive l'interface Web.
Lors du test, seul 127.0.0.1:19090 écoutait pour ce processus. HappyBase
s'y est connecté et a vérifié en lecture seule la présence de la table
fraude_ml_alertes. Le processus de test a ensuite été arrêté avec Ctrl+C ;
le Thrift principal est resté actif sur 127.0.0.1:9090.

Ce test utilisait le HBase et les données existants : il ne valide pas
une installation HBase complète sur une machine neuve. Vérifier les
ports et adapter les chemins avant tout nouveau lancement.

### Test de création d'une table HBase

Sur le HBase existant, une table de test distincte a été créée via
HappyBase avec une famille info et max_versions=1. Sa présence et sa
configuration ont été vérifiées en lecture seule ; la table du projet
fraude_ml_alertes était toujours visible.

La table de test créée est essai_installation_797d20a80b79. Elle est
conservée pour l'instant. La visibilité de la table du projet ne constitue
pas une vérification complète de ses données.

Le script code/creer_table_hbase.py vérifie par défaut si la table
fraude_ml_alertes existe. L'option --creer demande sa création avec la
famille info et max_versions=1 uniquement si elle est absente.

Le mode vérification a été testé sur le HBase existant. Le refus d'une
table existante et la demande de création ont été testés avec HappyBase
simulé ; la création réelle par ce script reste à tester sur une
installation neuve.

Ne pas supprimer ou recréer une table existante pour appliquer cette
procédure. En cas d'erreur pendant une création, vérifier si la table a
été créée avant de réessayer.

## Zeppelin : observations

Sur le PC de test, Zeppelin 0.12.1 netinst est installé sous
~/projet-fraude-ml/logiciels/zeppelin/zeppelin-0.12.1-bin-netinst.
Lors du contrôle, le processus Zeppelin écoutait sur 127.0.0.1:8080.

Le fichier interpreter.json indiquait le Python du venv Spark :
~/projet-fraude/venv_spark/bin/python. Avec python_lib dans PYTHONPATH,
ce Python a pu importer Pandas 2.2.3 et HappyBase 1.2.0.

La planification cron était activée dans zeppelin-site.xml. Les copies
destinées au dépôt sont dans documentation/notebooks. Leurs JSON sont
valides ; les champs de résultats et le champ cron contrôlés étaient vides.
Cela ne garantit pas l'absence de données sensibles ailleurs dans les
notes. Leur import sur une installation neuve reste à tester.

Ne pas publier le fichier d'authentification, les identifiants, les tickets
de session ou les journaux sensibles. L'installation complète, la
configuration sécurisée et les réglages d'interpréteur restent à documenter
et à valider sur une machine neuve.

### Test d'import des notes

Les deux copies de documentation ont été importées sous des noms de test
distincts sur l'installation Zeppelin existante. Aucune expression cron
n'était affichée dans le menu de planification des copies lors du contrôle.

- Recherche d'alerte : une clé absente a produit le message attendu et
  une clé présente a affiché l'alerte.
- Tableau de bord : l'exécution manuelle a affiché trois alertes confirmées
  parmi les lignes examinées.

Les notes originales étaient toujours présentes après le test. Une
sauvegarde locale des fichiers de notes a été réalisée avant l'import ;
elle peut contenir des données sensibles et ne doit pas être publiée.

Le tableau de bord limité utilisé lors du premier test examinait au
maximum les 1 000 premières clés HBase et pouvait manquer des alertes.

La copie destinée au dépôt utilise désormais un scan complet avant le tri.
Elle a été testée sur les données actuelles et avec 1 001 clés simulées.
Son coût en temps et mémoire augmente avec la taille de la table ; le
résultat n'est pas nécessairement un instantané cohérent pendant les
écritures concurrentes. L'import et l'exécution restent à tester sur une
installation neuve.

## Dépendances et ordre de démarrage

Le fichier requirements.txt déclare PySpark 3.5.0, kafka-python 3.0.13,
HappyBase 1.2.0 et Pandas 2.2.3. Leur installation complète et leurs
dépendances transitives restent à vérifier dans un environnement neuf.
Le projet utilise aussi le connecteur Spark-Kafka compatible avec
PySpark 3.5.0 ; sa disponibilité doit être vérifiée.

Ordre de vérification proposé pour l'installation locale :

1. Vérifier Java, Python, Hadoop et les chemins de configuration.
2. Démarrer et vérifier HDFS, puis préparer les dossiers nécessaires.
3. Démarrer Kafka et vérifier le topic du projet.
4. Démarrer HBase et Thrift, puis vérifier la table fraude_ml_alertes.
5. Vérifier le metastore et la table Hive. Sur une installation neuve,
   préparer l'historique nécessaire, puis entraîner et sauvegarder le
   modèle avant de démarrer le scoring.
6. Pour une installation déjà préparée, vérifier que le modèle et les
   checkpoints attendus sont disponibles. Démarrer l'archivage et le
   scoring, puis lancer le producteur lorsque les services sont prêts.
7. Démarrer Zeppelin si nécessaire et vérifier les notes importées avant
   d'activer une éventuelle planification.

Les scripts de traitement ne démarrent pas les services. Ne pas supprimer
les checkpoints pour reprendre une exécution. Le dataset, le modèle et les
données d'exécution ne sont pas fournis par le dépôt.

Cet ordre est un guide provisoire, pas une procédure complète validée sur
une machine neuve. Adapter les chemins, ports et paramètres à l'installation.

### Test du fichier requirements.txt

Un venv séparé avec Python 3.11.18 a été créé sous data. L'installation
de requirements.txt a réussi et pip check n'a signalé aucun conflit.
Les imports des dépendances principales ont réussi.

Un test Spark local a utilisé Python 3.11 pour le driver et le worker ;
un aller-retour simple entre Pandas et Spark a réussi. Depuis ce venv,
sans python_lib, kafka-python a vu le topic du projet et HappyBase a vu
la table HBase via les services existants.

Le connecteur Spark-Kafka 3.5.0 a ensuite été testé avec ce venv et un
répertoire Ivy séparé : Spark a lu le message attendu sur un topic du
broker Kafka de test. Ce test ne prouve pas qu'aucun autre cache local
n'a été utilisé.

Lors de ce test, NumPy 2.4.6 et thriftpy2 0.7.3 ont notamment été
installés comme dépendances transitives. Ces versions ne sont pas toutes
épinglées dans requirements.txt et pourraient différer ultérieurement.

Ces contrôles ne remplacent pas un test du pipeline complet sur une
installation neuve. Le venv de test reste une donnée locale hors dépôt.

## Préparation initiale du modèle : points vérifiés

Le producteur de rejeu lit ~/projet-fraude-ml/creditcard.csv et envoie
100 lignes par défaut. L'option --limite 0 désigne le fichier complet.
Chaque lancement produit un nouvel identifiant de rejeu : le noter et
définir FRAUDE_REJEU_ID pour sélectionner ce rejeu lors de la préparation,
de l'entraînement et des autres scripts qui utilisent cette variable.

L'archivage lit le topic Kafka et écrit des fichiers Parquet partitionnés
dans HDFS. Le script creer_table_hive.py crée une table externe pointant
vers cette archive et enregistre les partitions déjà présentes. Il n'est
pas conçu comme une commande de rafraîchissement d'une table existante ;
les nouvelles partitions doivent être enregistrées séparément.

Le script preparer_donnees.py contrôle les données du rejeu sélectionné ;
il ne sauvegarde pas un nouveau jeu préparé. Le script entrainer_modele.py
utilise ce rejeu et refuse le chemin de modèle s'il existe déjà. Ce
contrôle ne garantit pas la protection contre des lancements concurrents.

L'entraînement affiche une validation au seuil 0,5. Le seuil 0,05 utilisé
par le scoring est choisi séparément et n'est pas intégré au modèle
sauvegardé. Les chemins et les coupures chronologiques correspondent au
projet testé et doivent être revus avant réutilisation.

La procédure complète, notamment la vérification d'un archivage complet
et l'enregistrement des nouvelles partitions, reste à détailler et à
valider sur une installation neuve. Ne pas lancer un rejeu complet ou un
entraînement sur les données actives sans en comprendre les effets.

### Contrôle du rejeu dans Hive

Sur l'installation testée, une requête Spark en lecture sur la table Hive
a vérifié le rejeu complet identifié par FRAUDE_REJEU_ID. Résultat :
284807 lignes, 284807 identifiants distincts et aucun identifiant absent.

Le checkpoint d'archivage vérifié indiquait l'offset exclusif 284925 pour
la partition 0 au commit 13. Cet offset et les comptes Hive répondent à
des questions différentes : aucun ne prouve à lui seul l'intégrité de
toutes les valeurs ni la visibilité des partitions futures.

Pour un nouveau rejeu, utiliser son propre identifiant et vérifier les
comptes attendus après archivage et enregistrement des partitions.
Ne pas ouvrir simultanément le metastore Derby depuis plusieurs processus
Spark. La procédure complète sur une installation neuve reste à valider.

### Test isolé de réparation des partitions Hive

Un test avec un metastore Derby et des fichiers Parquet locaux séparés
a donné les comptes attendus : une ligne après enregistrement de la
première partition, toujours une ligne après ajout d'une seconde
partition, puis deux lignes après MSCK REPAIR TABLE.

Une première tentative avait échoué car le driver utilisait Python 3.11
et le worker Python 3.14. Le test a réussi après avoir défini
PYSPARK_PYTHON et PYSPARK_DRIVER_PYTHON vers le Python 3.11 du venv.

MSCK REPAIR TABLE modifie les métadonnées du metastore ; ce n'est pas une
simple lecture. Le test local ne valide pas à lui seul une procédure sur
la table HDFS du projet. Ne pas ouvrir simultanément le metastore Derby
depuis plusieurs processus Spark.

### Script de réparation des partitions Hive

Le script code/reparer_partitions_hive.py vérifie la table du projet, son
emplacement attendu et sa colonne de partition. Sans option, il compte
les partitions connues et ne lance pas de réparation. L'option --appliquer
exécute MSCK REPAIR TABLE et modifie les métadonnées du metastore.

Le mode vérification a été testé sur la table existante : quatre partitions
étaient connues. La branche --appliquer et le refus d'un emplacement
inattendu ont été testés avec une session Spark simulée, pas sur la table
réelle. MSCK a été testé séparément sur un metastore et des fichiers locaux.

Le chemin attendu est propre au PC de test. Ces contrôles ne protègent
pas contre toutes les erreurs ou modifications concurrentes. Avant toute
utilisation, s'assurer que le metastore Derby est libre et comprendre
l'effet de l'opération. L'utilisation réelle du script avec --appliquer
reste à valider dans un environnement approprié.
