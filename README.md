# Détection de fraude bancaire en temps quasi réel

### Projet Big Data : ingestion, archivage, apprentissage automatique et visualisation

[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.1-231F20?logo=apachekafka)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Hadoop](https://img.shields.io/badge/Apache%20Hadoop-3.3.6-66CCFF?logo=apachehadoop&logoColor=black)](https://hadoop.apache.org/)
[![Apache HBase](https://img.shields.io/badge/Apache%20HBase-2.6.7-DC382D)](https://hbase.apache.org/)
[![Apache Zeppelin](https://img.shields.io/badge/Apache%20Zeppelin-0.12.1-365F91)](https://zeppelin.apache.org/)

> **Nature du projet.** Ce système est un prototype pédagogique de détection d’anomalies à partir d’un jeu de données historique rejoué. Il produit des alertes simulées : il ne traite pas de transactions bancaires réelles et ne bloque aucun paiement. Les performances présentées sont celles d’une expérience précise et ne constituent pas une garantie de généralisation.

---

## Sommaire

1. [Présentation et objectifs](#1-présentation-et-objectifs)
2. [Architecture générale](#2-architecture-générale)
3. [Technologies et environnement](#3-technologies-et-environnement)
4. [Jeu de données](#4-jeu-de-données)
5. [Chaîne de traitement](#5-chaîne-de-traitement)
6. [Méthodologie de machine learning](#6-méthodologie-de-machine-learning)
7. [Résultats expérimentaux](#7-résultats-expérimentaux)
8. [Alertes HBase et tableau de bord](#8-alertes-hbase-et-tableau-de-bord)
9. [Organisation du dépôt](#9-organisation-du-dépôt)
10. [Prérequis et utilisation](#10-prérequis-et-utilisation)
11. [Vérifications réalisées](#11-vérifications-réalisées)
12. [Limites et sécurité](#12-limites-et-sécurité)
13. [Perspectives](#13-perspectives)
14. [Conclusion](#14-conclusion)
15. [Références](#15-références)

---

## 1. Présentation et objectifs

La détection de fraude est un problème de classification fortement déséquilibré : les transactions frauduleuses sont rares par rapport aux transactions normales. Un système utile doit donc non seulement traiter les données rapidement, mais aussi équilibrer la détection des fraudes et le nombre de fausses alertes.

Ce projet met en œuvre une chaîne Big Data locale qui **rejoue des transactions historiques** et les traite sous forme de flux. L’architecture sépare :

- l’**ingestion** des messages dans Kafka ;
- l’**archivage** des transactions en Parquet dans HDFS ;
- la **préparation et l’entraînement** d’un modèle Spark MLlib ;
- le **scoring** des transactions et l’enregistrement des alertes dans HBase ;
- la **consultation** des alertes dans Apache Zeppelin.

### Objectifs opérationnels

1. Construire une chaîne de traitement de bout en bout à partir d’un fichier CSV.
2. Conserver un historique exploitable et permettre la reprise des traitements de flux.
3. Entraîner un modèle sans utiliser la classe réelle comme variable d’entrée.
4. Choisir un seuil de décision sur un jeu de validation distinct du jeu de test.
5. Enregistrer et visualiser les alertes produites, avec des informations de suivi.
6. Documenter les résultats, les limites et les conditions de reproduction.

---

## 2. Architecture générale

![Architecture générale du projet](documentation/architecture.svg)


L’archivage et le scoring possèdent des **checkpoints distincts**. L’entraînement s’appuie sur l’historique archivé et un rejeu sélectionné ; le scoring charge ensuite le modèle sauvegardé pour traiter de nouvelles transactions du flux.

---

## 3. Technologies et environnement

| Composant | Version / configuration testée | Rôle |
|---|---|---|
| Apache Hadoop / HDFS | 3.3.6 ; environnement local | Stockage distribué de l’historique, du modèle et de données HBase |
| Apache Kafka | 3.9.1 ; KRaft, un nœud | Ingestion et distribution des messages |
| Apache Spark / PySpark | 3.5.0 | Traitement de flux, SQL et machine learning |
| Spark MLlib | Inclus dans Spark 3.5.0 | Préparation des variables et régression logistique |
| Hive / metastore Spark | Derby embarqué | Catalogue de la table externe sur les données Parquet |
| Apache HBase | 2.6.7, construit pour Hadoop 3.3.6 | Stockage des alertes |
| HBase Thrift1 / HappyBase | HappyBase 1.2.0 | Accès Python à HBase |
| Apache Zeppelin | 0.12.1 netinst | Tableau de bord et recherche d’alertes |
| Python | 3.11.18 pour le venv Spark | Producteur, scripts PySpark et visualisation |
| Pandas | 2.2.3 | Mise en forme des résultats dans Zeppelin |

L’environnement a été testé sur un ordinateur Ubuntu local avec 14 Gio de RAM. Les services ne constituent pas un cluster de production. Le terminal contrôlé avait `JAVA_HOME` pointant vers OpenJDK 11, tandis que le `java` du `PATH` pointait vers OpenJDK 17 ; le Java effectivement utilisé doit être vérifié pour chaque composant. Hadoop 3.3 prend en charge Java 8 et 11 à l’exécution selon sa documentation de compatibilité.

Le connecteur utilisé pour lire Kafka depuis Spark est :

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
```

Les dépendances Python directes sont déclarées dans [`requirements.txt`](requirements.txt). Le dataset, les logiciels installés localement, les données d’exécution et le modèle ne sont pas inclus dans le dépôt.

---

## 4. Jeu de données

### 4.1 Source

Le projet utilise le jeu **Credit Card Fraud Detection**, mis à disposition sur Kaggle :

- [Accéder au jeu de données](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud)
- Nom attendu par le producteur : `creditcard.csv` à la racine du projet sur le PC testé.
- Le fichier CSV n’est pas distribué dans ce dépôt.

### 4.2 Composition du fichier vérifié

| Classe | Transactions | Proportion approximative |
|---|---:|---:|
| Normales — `Class = 0` | 284 315 | 99,83 % |
| Frauduleuses — `Class = 1` | 492 | 0,17 % |
| **Total** | **284 807** | **100 %** |

Les colonnes utilisées dans le projet sont :

- `V1` à `V28` : variables numériques déjà transformées dans le jeu de données ;
- `Amount` : montant de la transaction ;
- `Time` : temps relatif en secondes, utilisé pour la séparation chronologique ; ce n’est pas une date réelle ;
- `Class` : classe réelle, utilisée pour l’entraînement et l’évaluation.

**Prévention de fuite de données :** `Class` n’est pas une variable d’entrée du modèle et n’est pas sélectionnée comme feature dans le scoring. `Time` sert à construire les ensembles chronologiques, mais ne fait pas partie des 29 variables d’entrée du modèle. Le rejeu transporte néanmoins les colonnes du CSV dans le message ; dans un système réel, la disponibilité des étiquettes, la confidentialité et la gouvernance des données devraient être traitées séparément.

### 4.3 Déséquilibre des classes

Moins de deux transactions sur mille appartiennent à la classe frauduleuse dans le fichier vérifié. Une bonne exactitude globale seule ne suffit donc pas à évaluer le modèle. Le projet examine en particulier la **précision**, le **rappel**, le **score F1** et l’**aire sous la courbe précision-rappel**.

---

## 5. Chaîne de traitement

### 5.1 Ingestion et rejeu dans Kafka

Le producteur [`code/producteur_rejeu.py`](code/producteur_rejeu.py) lit le CSV et envoie des messages JSON vers le topic :

```text
transactions-fraude-ml
```

Chaque message comprend notamment :

- un `rejeu_id` généré pour le lancement ;
- un `transaction_id` de la forme `ligne-000001` ;
- un horodatage d’envoi en millisecondes ;
- les données de la ligne CSV.

Le producteur attend les confirmations d’envoi par lots, avec `acks=all`. Dans la configuration locale testée, la réplication Kafka est de **1** : `acks=all` ne crée donc pas de redondance supplémentaire.

Par défaut, le script envoie **100 lignes**. L’option `--limite 0` désigne le fichier complet. Chaque lancement génère un nouvel identifiant de rejeu. **Un rejeu envoie de nouveaux messages : ne pas le lancer sur un environnement actif sans en comprendre les effets.**

### 5.2 Archivage dans HDFS et consultation Hive

[`code/archivage_streaming.py`](code/archivage_streaming.py) lit Kafka avec Spark Structured Streaming et écrit :

- le message JSON brut ;
- le topic, la partition, l’offset et l’horodatage Kafka ;
- une partition `heure_ingestion` ;
- des fichiers **Parquet** dans HDFS.

Un checkpoint HDFS distinct permet la reprise de l’archivage. La table externe Hive `fraude_ml.transactions_brutes` pointe vers l’historique. De nouvelles partitions peuvent devoir être enregistrées avec `MSCK REPAIR TABLE` ; cette opération modifie les métadonnées du metastore et ne doit pas être confondue avec une simple lecture.

Le metastore Spark utilise Derby embarqué. Il ne doit pas être ouvert simultanément par plusieurs processus Spark. Le script de création de la table Hive n’est pas une commande de rafraîchissement : il ne faut pas le relancer simplement parce que la table existe déjà.

### 5.3 Préparation des données

[`code/preparer_donnees.py`](code/preparer_donnees.py) charge un rejeu depuis la table Hive et extrait les 29 variables d’entrée, le temps relatif, la classe et l’identifiant de transaction. Il vérifie notamment les valeurs numériques manquantes ou invalides.

Le rejeu est choisi par la variable d’environnement `FRAUDE_REJEU_ID`. Sans cette variable, le code utilise l’identifiant du rejeu complet de l’installation d’origine ; il doit donc être adapté pour une nouvelle installation. Ce script effectue des contrôles : il ne sauvegarde pas un nouveau dataset préparé.

### 5.4 Scoring et stockage des alertes

[`code/scoring_hbase.py`](code/scoring_hbase.py) :

1. charge le `PipelineModel` depuis HDFS ;
2. lit les transactions du topic Kafka en micro-lots ;
3. contrôle la structure du message et les valeurs d’entrée ;
4. calcule la probabilité de fraude ;
5. compare explicitement cette probabilité au seuil **0,05** ;
6. enregistre les alertes au-dessus du seuil dans HBase via Thrift1.

Le flux de scoring dispose de son propre checkpoint et utilise `startingOffsets=latest` lors d’un nouveau démarrage sans checkpoint correspondant. En reprise, les offsets du checkpoint sont déterminants. La suppression ou la modification d’un checkpoint peut donc changer le comportement du traitement.

---

## 6. Méthodologie de machine learning

### 6.1 Séparation chronologique

La séparation suit l’ordre du temps relatif `Time`. Les coupures ont été calculées à partir de la valeur maximale observée, **172 792 secondes** :

| Ensemble | Intervalle | Normales | Fraudes | Total |
|---|---|---:|---:|---:|
| Entraînement | `Time < 120 954,4 s` | 171 730 | 360 | 172 090 |
| Validation | `120 954,4 ≤ Time < 146 873,2 s` | 59 526 | 61 | 59 587 |
| Test | `Time ≥ 146 873,2 s` | 53 059 | 71 | 53 130 |
| **Total** | | **284 315** | **492** | **284 807** |

Les seuils correspondent à **70 % et 85 % de la plage de temps**, pas à une garantie de 70 % et 15 % des lignes. La séparation chronologique limite l’utilisation de données futures pour l’entraînement, mais ne démontre pas à elle seule la performance sur d’autres périodes ou d’autres populations.

### 6.2 Pipeline Spark MLlib

Le pipeline est composé de :

1. **VectorAssembler** : rassemble `V1` à `V28` et `Amount` dans un vecteur brut ;
2. **StandardScaler** : ajuste l’échelle sur l’ensemble d’entraînement (`withStd=True`, `withMean=False`) ;
3. **LogisticRegression** : produit une probabilité de fraude (`maxIter=30`, `regParam=0,001`).

Le normaliseur est ajusté uniquement sur les données d’entraînement. Le modèle sauvegardé est un `PipelineModel` Spark stocké dans HDFS sur l’installation testée.

### 6.3 Choix du seuil

Le script de comparaison a évalué les seuils `0,01`, `0,05`, `0,10`, `0,20`, `0,30` et `0,50` sur la **validation**. Le seuil **0,05** a été retenu parmi ces valeurs pour son F1 sur cet ensemble, puis figé avant l’évaluation finale.

> Le seuil 0,05 n’est pas intégré au `PipelineModel` sauvegardé. Il est appliqué explicitement par les scripts de scoring. L’entraînement affiche aussi des métriques au seuil par défaut 0,5 : elles ne doivent pas être confondues avec les résultats au seuil 0,05.

### 6.4 Définitions des métriques

- **Vrai positif (VP)** : fraude correctement signalée.
- **Faux positif (FP)** : transaction normale signalée comme suspecte.
- **Vrai négatif (VN)** : transaction normale non signalée.
- **Faux négatif (FN)** : fraude non détectée.

```text
Précision = VP / (VP + FP)
Rappel    = VP / (VP + FN)
F1        = 2 × précision × rappel / (précision + rappel)
```

L’aire précision-rappel résume la relation entre précision et rappel sur différents seuils. Elle est particulièrement informative dans cette expérience à classes déséquilibrées.

---

## 7. Résultats expérimentaux

### 7.1 Validation : seuil retenu à 0,05

| Mesure | Résultat |
|---|---:|
| Vrais positifs | 48 |
| Faux positifs | 25 |
| Faux négatifs | 13 |
| Précision | 0,6575 |
| Rappel | 0,7869 |
| F1 | 0,7164 |
| Aire précision-rappel | 0,5297 |

Le seuil a été choisi sur la validation, et non sur le test final.

### 7.2 Évaluation finale : seuil figé à 0,05

| Classe réelle / décision | Alerte | Pas d’alerte | Total |
|---|---:|---:|---:|
| Fraude | **49 VP** | 22 FN | 71 |
| Normale | 17 FP | **53 042 VN** | 53 059 |
| **Total** | **66** | **53 064** | **53 130** |

| Mesure | Résultat |
|---|---:|
| Précision fraude | **0,7424** |
| Rappel fraude | **0,6901** |
| F1 fraude | **0,7153** |
| Aire sous la courbe précision-rappel | **0,6077** |

**Lecture des résultats :** sur les 71 fraudes de l’ensemble de test, 49 ont été détectées et 22 ne l’ont pas été. Sur les 66 alertes produites au seuil choisi, 49 correspondent à des fraudes et 17 à des transactions normales. Ces résultats concernent uniquement la séparation et le fichier testés ; ils ne constituent pas une validation métier ou une garantie de performance future.

### 7.3 Observation de latence

Lors d’un test local unique, une alerte a été associée à :

- **5 130 ms** entre l’horodatage d’envoi et la confirmation observée après la première écriture HBase ;
- environ **73 057 ms** entre l’envoi et la première détection observée dans le navigateur.

La confirmation finale est matérialisée par une seconde écriture HBase. Le délai navigateur inclut notamment les conditions de traitement et de rafraîchissement observées ; une planification d’une minute était utilisée dans cette démonstration. **Il s’agit d’une seule observation approximative, non d’une moyenne, d’un percentile ou d’une garantie de service.**

---

## 8. Alertes HBase et tableau de bord

### 8.1 Table d’alertes

| Élément | Valeur dans le projet testé |
|---|---|
| Table | `fraude_ml_alertes` |
| Famille | `info` |
| Clé de ligne | `rejeu_id#transaction_id` |
| Accès Python | HappyBase via Thrift1 |
| Adresse Thrift observée | `127.0.0.1:9090` |

Une alerte contient notamment le score, le seuil, le modèle, l’identifiant du rejeu, l’offset Kafka, des horodatages et son état.

L’écriture s’effectue en deux étapes : les informations sont d’abord écrites avec l’état `EN_COURS`, puis une seconde écriture ajoute la mesure et passe l’état à `CONFIRMEE`. Une panne entre les deux peut laisser une ligne incomplète. Une reprise peut réécrire la même clé, mais cette conception **ne garantit pas une sémantique exactement une fois dans tous les cas**.

### 8.2 Notes Zeppelin

Le dépôt contient deux copies de notes :

- [`documentation/notebooks/tableau-de-bord.zpln`](documentation/notebooks/tableau-de-bord.zpln) : consultation des alertes confirmées ;
- [`documentation/notebooks/recherche-alerte.zpln`](documentation/notebooks/recherche-alerte.zpln) : recherche par clé HBase.

Des imports sous des noms de test ont réussi sur l’installation Zeppelin existante. La recherche a été vérifiée avec une clé absente et une clé présente. L’exécution manuelle du tableau de bord a affiché trois alertes confirmées dans les données alors examinées. Les copies de test ont été contrôlées sans expression cron affichée.

### 8.3 Scan complet et coût

La copie du tableau de bord présente dans le dépôt utilise un **scan complet** de la table, puis filtre et trie les alertes. Un test en mémoire sur 1 001 clés a montré qu’une alerte placée après les 1 000 premières était trouvée et triée. La copie a aussi été exécutée sur les données disponibles du PC testé.

Cette approche évite la limite fixe de 1 000 clés, mais sa durée et sa consommation mémoire augmentent avec la taille de la table. En présence d’écritures concurrentes, le résultat n’est pas nécessairement un instantané global cohérent. La note Zeppelin originale, conservée séparément sur le PC testé, utilisait encore la limite de 1 000 clés ; une version importée et la version du dépôt ne doivent donc pas être supposées identiques sans vérification.

---

## 9. Organisation du dépôt

```text
.
├── README.md
├── requirements.txt
├── code/
│   ├── producteur.py                 # Producteur de transactions
│   ├── producteur_rejeu.py           # Rejeu du CSV vers Kafka
│   ├── archivage_streaming.py        # Kafka → Parquet/HDFS
│   ├── initialiser_metastore.py      # Initialisation d’un metastore neuf
│   ├── creer_table_hive.py           # Création de la table externe Hive
│   ├── reparer_partitions_hive.py    # Contrôle / réparation des partitions
│   ├── preparer_donnees.py           # Chargement et contrôles du rejeu
│   ├── entrainer_modele.py           # Entraînement du pipeline MLlib
│   ├── comparer_seuils.py            # Comparaison sur validation
│   ├── evaluer_test.py               # Évaluation sur le test
│   ├── choisir_exemple.py            # Sélection d’un exemple
│   ├── scoring_console.py            # Scoring vers la console
│   ├── scoring_hbase.py              # Scoring et alertes HBase
│   └── creer_table_hbase.py          # Vérification / création de table
├── scripts/
│   ├── lancer_archivage.sh
│   ├── lancer_scoring.sh
│   ├── preparer_kafka_neuf.sh
│   ├── initialiser_kafka_neuf.sh
│   ├── preparer_hdfs_test.py
│   ├── verifier_hdfs_test.py
│   ├── verifier_hdfs_effectif.sh
│   └── initialiser_hdfs_test.sh      # Simulation, pas de formatage HDFS
└── documentation/
    ├── architecture.svg
    ├── installation.md
    ├── guide_installation_provisoire.md
    ├── exemples/kafka.properties.example
    └── notebooks/
        ├── tableau-de-bord.zpln
        └── recherche-alerte.zpln
```

Les scripts d’initialisation et de test ont des périmètres et des limites spécifiques. Consulter la documentation avant utilisation ; la présence d’un script dans le dépôt ne signifie pas qu’il convient à un stockage existant ou à une installation de production.

---

## 10. Prérequis et utilisation

### 10.1 Documentation d’installation

- [Guide d’installation et journal des tests](documentation/installation.md)
- [Guide d’installation provisoire](documentation/guide_installation_provisoire.md)
- [Configuration Kafka d’exemple](documentation/exemples/kafka.properties.example)

> **Attention :** une installation complète de zéro sur une autre machine n’a pas été validée. Les guides distinguent les opérations testées de celles qui restent à vérifier. Adapter les chemins et ports ; ne pas reformater un stockage existant.

### 10.2 Dépendances

Les versions directes déclarées sont :

```text
pyspark==3.5.0
kafka-python==3.0.13
happybase==1.2.0
pandas==2.2.3
```

Un environnement virtuel Python 3.11 distinct a permis d’installer ces dépendances et de vérifier les imports. Les dépendances transitives ne sont pas toutes verrouillées et peuvent évoluer. Le connecteur Spark-Kafka a lu un message sur un broker de test avec ce venv et un répertoire Ivy séparé ; l’utilisation éventuelle d’autres caches locaux n’a pas été exclue.

### 10.3 Lancement sur l’installation déjà configurée

Les commandes suivantes correspondent au PC testé. Elles supposent que **HDFS, Kafka, HBase et Thrift sont déjà configurés et démarrés**, que les chemins correspondent à la machine et que le modèle et les checkpoints appropriés sont disponibles. Elles ne constituent pas une installation neuve.

Dans un terminal :

```bash
cd ~/projet-fraude-ml
./scripts/lancer_archivage.sh
```

Dans un autre terminal :

```bash
cd ~/projet-fraude-ml
./scripts/lancer_scoring.sh
```

Les scripts utilisent par défaut `~/projet-fraude/venv_spark`. Si nécessaire, définir `SPARK_SUBMIT` et `PYTHON_SPARK` vers les exécutables de l’environnement approprié. Ils ne démarrent pas les services sous-jacents.

Pour sélectionner un rejeu historique lors de la préparation ou de l’entraînement, définir son propre identifiant :

```bash
export FRAUDE_REJEU_ID="identifiant_du_rejeu_complet"
```

Remplacer la valeur d’exemple par l’identifiant réellement affiché par le producteur. **Ne pas lancer un rejeu complet ni supprimer des checkpoints sans avoir évalué les conséquences sur les données actives.**

### 10.4 Arrêt et reprise

Les traitements lancés au premier plan peuvent être arrêtés avec `Ctrl+C` dans **leur propre terminal**. Conserver les checkpoints si l’objectif est de reprendre. Éviter les scripts d’arrêt généraux lorsqu’une instance de test et une instance principale coexistent : ils pourraient viser le mauvais processus.

---

## 11. Vérifications réalisées

| Vérification | Résultat observé | Limite |
|---|---|---|
| Rejeu complet visible dans Hive | 284 807 lignes, 284 807 identifiants distincts, aucun identifiant absent | Ne vérifie pas chaque valeur du fichier |
| Checkpoint d’archivage | Au contrôle, commit 13 : offset exclusif 284 925 sur la partition 0 | Instantané d’une installation ; ne prouve pas seul la complétude Hive |
| Modèle | Validation puis test avec seuil 0,05 figé | Pas de validation sur une autre population |
| HDFS isolé | Création d’un stockage de test, écriture et lecture d’un fichier | Ne valide pas une installation neuve complète |
| Kafka isolé | Broker, topic, envoi et lecture testés | Le script d’initialisation modifié ensuite a été retesté avec Kafka simulé seulement |
| Spark-Kafka | Lecture réussie d’un message sur un broker de test avec le nouveau venv | Caches locaux éventuels non totalement exclus |
| Hive / partitions | `MSCK REPAIR TABLE` testé sur metastore et Parquet locaux isolés | Pas de validation complète sur un HDFS neuf |
| HBase / Thrift | Connexion, présence de la table et création d’une table de test distincte | La création réelle par le script dédié reste à tester sur une installation neuve |
| Zeppelin | Imports et exécutions manuelles des deux notes sur l’installation existante | Installation et import sur une machine neuve non validés |
| Scan du tableau de bord | Exécution sur les données actuelles et test simulé de 1 001 clés | Performances sur grande table non mesurées |

Les contrôles de syntaxe et la recherche limitée de motifs de secrets ne garantissent ni le fonctionnement dans tous les cas ni l’absence de toute donnée sensible.

---

## 12. Limites et sécurité

### Limites techniques

- **Environnement local :** configuration à un seul nœud ; absence de redondance Kafka/HDFS dans les configurations testées.
- **Installation reproductible :** le parcours complet sur une nouvelle machine n’a pas été validé.
- **Chemins codés en dur :** plusieurs scripts utilisent `localhost`, l’utilisateur et les chemins HDFS du PC testé.
- **Derby :** un metastore embarqué ne doit pas être ouvert simultanément par plusieurs processus Spark.
- **Écriture HBase :** deux écritures par alerte et absence de garantie exactement une fois dans tous les scénarios de panne.
- **Scan complet :** coût croissant en temps et mémoire ; pas de garantie d’instantané global pendant des écritures concurrentes.
- **Latence :** mesures ponctuelles ; elles ne représentent ni une distribution ni une garantie de performance.

### Limites du modèle

- Les résultats correspondent à un jeu de données et à une séparation particulière.
- Le fichier est fortement déséquilibré et les 71 fraudes du test ne suffisent pas à établir une robustesse universelle.
- Un seuil choisi pour le F1 expérimental n’est pas nécessairement optimal selon les coûts métier des fraudes manquées et des fausses alertes.
- La dérive des données, la calibration, les biais et le suivi du modèle ne sont pas traités comme dans une mise en production.

### Sécurité

- Ne pas exposer Kafka, HBase, Thrift ou Zeppelin sur un réseau non fiable sans conception et configuration de sécurité adaptées.
- Sur le PC initial, le Kafka principal écoutait sur toutes les interfaces ; l’exemple de configuration locale utilise `127.0.0.1`.
- Ne jamais publier de mots de passe, tickets de session, clés, fichiers d’authentification ou journaux sensibles.
- Le dataset, les données d’exécution, les checkpoints, le modèle, les logiciels locaux et les sauvegardes restent hors du dépôt, sauf décision explicite et vérification appropriée.

---

## 13. Perspectives

- Tester l’installation complète et la reprise du pipeline dans un environnement neuf séparé.
- Paramétrer les chemins, ports et identifiants aujourd’hui spécifiques au PC testé.
- Retester sur un stockage Kafka neuf le script d’initialisation après sa dernière correction.
- Améliorer l’observabilité, la gestion des erreurs et les tests automatisés.
- Étudier un **index chronologique HBase** pour éviter les scans complets, avec une stratégie de reprise et de cohérence adaptée.
- Mesurer les performances sur des volumes plus importants et sur plusieurs exécutions.
- Étudier la calibration, la dérive et l’évaluation sur des données distinctes, avec des critères métier explicites.
- Renforcer la sécurité et la disponibilité avant toute utilisation hors d’un contexte pédagogique local.

---

## 14. Conclusion

Ce projet démontre l’intégration d’un producteur Kafka, de Spark Structured Streaming, de HDFS/Hive, de Spark MLlib, de HBase et de Zeppelin au sein d’une chaîne locale de détection de fraude. Le modèle entraîné sur des données chronologiques a atteint, sur l’ensemble de test décrit, une précision de **0,7424**, un rappel de **0,6901** et un F1 de **0,7153** au seuil figé de **0,05**.

Ces résultats illustrent le fonctionnement du prototype, sans prouver sa généralisation ni son aptitude à un usage bancaire réel. La reproduction sur une machine neuve, la montée en charge, la sécurité, la cohérence des écritures et la surveillance du modèle restent des travaux nécessaires pour dépasser le cadre pédagogique.

---

