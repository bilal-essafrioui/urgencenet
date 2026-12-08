# UrgenceNet.ma : pipeline Big Data pour un réseau hospitalier

Projet Écosystème Big Data 2, EMSI 5ème année, 2026-2027.
Binôme : `<Nom Prénom 1>` et `<Nom Prénom 2>`.

Pipeline de bout en bout pour UrgenceNet.ma (réseau fictif de 40 établissements à Casablanca, Rabat, Marrakech et Tanger) : ingestion des passages aux urgences dans Kafka, traitement avec Apache Spark (RDD, Spark SQL, Structured Streaming), stockage dans un Data Lake MinIO (Bronze, Silver, Gold en Parquet et Delta Lake), puis analyse du réseau de transferts avec GraphFrames (PySpark) et GraphX (Scala).

Les données sont **entièrement synthétiques** : les identifiants patients (`P-08812`) sont des pseudonymes sans lien avec des personnes réelles. Les résultats servent à une analyse pédagogique et ne constituent pas des recommandations médicales.

- **Jalon 1** : Parties 1 à 3 (cluster, RDD, DataFrames), rendu.
- **Jalon 2** : Parties 4 à 6 (streaming, pipeline de production, graphes).

## Architecture

```
producer.py ──► Kafka (topic urgences, 3 partitions)
                   │
                   ▼
         Spark Structured Streaming
                   │
                   ▼
   MinIO (bucket lake)
     bronze  ──►  silver  ──►  gold (Delta Lake, graphes)
                                 │
                                 ▼
                   GraphFrames (PySpark) + GraphX (Scala)
```

Historique : `producer.py --mode file` génère `urgences_history.jsonl`, traité en batch (Parties 2 et 3) puis utilisé pour construire le graphe (Partie 6).

## Versions utilisées

| Composant | Version |
|---|---|
| Docker / Compose | 29.2.1 / v5.0.2 |
| Spark (Master + 2 Workers) | 3.5.3 (`apache/spark:3.5.3-python3`) |
| Scala (spark-shell) | 2.12.18 |
| Java (conteneurs Spark) | OpenJDK 11.0.24 |
| Python (conteneur Jupyter) | 3.8.10 |
| Kafka (mode KRaft) | 3.9.0 (`apache/kafka:3.9.0`) |
| MinIO | `cgr.dev/chainguard/minio:latest` (images officielles retirées) |
| JupyterLab | 4.2.5 (image construite depuis `jupyter/Dockerfile`) |
| Connecteur S3 | `org.apache.hadoop:hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` |
| Connecteur Kafka pour Spark | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` |
| GraphFrames (JVM) | `graphframes:graphframes:0.8.4-spark3.5-s_2.12` (dépôt `https://repos.spark-packages.org/`) |
| GraphFrames (Python) | `graphframes==0.6` (module d'enveloppe, requis par Python 3.8) |
| Client producteur | `kafka-python==2.0.6` (sur la machine hôte) |
| Visualisation | `networkx`, `matplotlib` |

Les paquets Python de Jupyter sont installés dans le conteneur en cours d'exécution ; les réinstaller après un `docker compose up --build` (voir étape 8).

## Structure du dépôt

```
docker-compose.yml         services Docker (Kafka, Spark, MinIO, Jupyter)
jupyter/Dockerfile         image Jupyter + PySpark
producer/                  producer.py (générateur d'événements)
data/                      données générées (non versionnées)
notebooks/
  partie1.ipynb            cluster et SparkSession
  partie2.ipynb            RDD (batch)
  partie3.ipynb            DataFrames, Spark SQL, Catalyst
  partie4.ipynb            Structured Streaming depuis Kafka
  partie5.ipynb            pipeline Silver / Gold, fenêtres, reprise
  partie6_graphframes.ipynb  construction du graphe, motifs, degrés
  partie6_anomalies.ipynb    comparaison, anomalies, exports, visualisation
graphx/
  partie6_graphx.scala     analyse GraphX (degrés, composantes, PageRank)
rapport/                   rapport PDF et captures
```

## Prérequis

- Docker Desktop (8 Go de RAM minimum ; limiter WSL2 à 5 Go dans `.wslconfig` avec `memory=5GB`).
- Python 3 sur la machine hôte, avec `pip install kafka-python==2.0.6` pour lancer le producteur Kafka.
- Un accès Internet au premier lancement (packages Spark téléchargés au démarrage, environ 250 Mo pour le connecteur S3).

## Lancer le projet

### 1. Démarrer les services

```
docker compose up -d --build
```

Interfaces : Spark Master http://localhost:8080 (2 Workers attendus), MinIO http://localhost:9001 (`admin` / `admin12345`), Jupyter http://localhost:8888, Spark UI http://localhost:4040.

### 2. Créer le bucket et le topic

Dans la console MinIO, créer le bucket `lake`. Puis créer le topic Kafka (3 partitions) :

```
docker exec urgence-kafka /opt/kafka/bin/kafka-topics.sh --create --topic urgences --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
```

### 3. Générer l'historique (Parties 2, 3 et 6)

```
docker exec urgence-jupyter python3 /workspace/producer/producer.py --mode file --n 50000 --output /workspace/data/urgences_history.jsonl --facilities /workspace/data/facilities.json --start-time 2026-11-01T00:00:00Z
```

Déposer ensuite dans MinIO (console web) : `data/urgences_history.jsonl` dans `lake/bronze/history/` et `data/facilities.json` dans `lake/bronze/facilities/`.

`facilities.json` contient un objet JSON par ligne (JSONL) : le lire **sans** l'option `multiLine`.

### 4. Jalon 1 : Parties 1 à 3

Exécuter dans l'ordre `notebooks/partie1.ipynb`, `partie2.ipynb`, `partie3.ipynb`. Un seul notebook doit tenir une SparkSession à la fois : exécuter `spark.stop()` (ou arrêter le kernel) avant d'ouvrir le suivant. Le Silver historique est écrit dans `lake/silver/urgences_history/`.

### 5. Jalon 2, Partie 4 : Structured Streaming

Sur la machine hôte, lancer le producteur Kafka (le port 29092 est le listener exposé à l'hôte ; Spark utilise `kafka:9092` à l'intérieur de Docker) :

```
cd producer
python producer.py --mode kafka --rate 20 --bootstrap-servers localhost:29092
```

Laisser le producteur tourner, puis exécuter `notebooks/partie4.ipynb` cellule par cellule : lecture du topic, sink console, sink Bronze (`lake/bronze/urgences_raw/`), comptage par ville et priorité, watermark de 10 minutes. Arrêter les requêtes entre deux étapes : `for q in spark.streams.active: q.stop()`.

### 6. Jalon 2, Partie 5 : pipeline de production

Producteur allumé, exécuter `notebooks/partie5.ipynb` dans l'ordre :

1. Session Spark (Kafka, S3A, Delta), schémas, lecture de `facilities.json`.
2. `build_clean()` : watermark, dédoublonnage (`dropDuplicatesWithinWatermark` sur `visit_id` et `status`), jointure stream-static avec le référentiel, colonne `wait_band`.
3. Sink **Silver** (`lake/silver/urgences_clean/`, Parquet partitionné par `city` et `date`), 3 à 5 minutes.
4. Arrêt des requêtes, puis fenêtres lues depuis le Silver : tumbling 10 min (sink **Gold Delta** `lake/gold/kpi_facility_10min/`), sliding 10 min / pas de 5 min, session 5 min par `desk_id`. Relecture de la table Delta et `DESCRIBE HISTORY`.
5. Preuve de reprise après arrêt : comptage avant et après redémarrage avec le même checkpoint, absence de doublons, offsets du checkpoint.

### 7. Jalon 2, Partie 6 : graphes

**a) Construction du graphe et GraphFrames** (`notebooks/partie6_graphframes.ipynb`, 9 cellules) : sommets (patients `P-`, établissements `F-`, services `D-`), arêtes (`ADMITTED_AT`, `TREATED_IN`, `HAS_DEPARTMENT`, `TRANSFERRED_TO`), contrôles par groupe hospitalier, transferts entre groupes (autorisés seulement vers un CHU), motifs `find()`, degrés, composantes connexes. La dernière cellule exporte les tables dans `lake/gold/graph_analysis/graph_tables/`.

**b) GraphX (Scala)** : arrêter la session Jupyter (`spark.stop()`), puis, depuis le dossier du dépôt :

```
docker cp graphx/partie6_graphx.scala urgence-spark-master:/tmp/partie6_graphx.scala
docker exec -it urgence-spark-master /opt/spark/bin/spark-shell --master local[2] --driver-memory 1g --packages org.apache.hadoop:hadoop-aws:3.3.4 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.access.key=admin --conf spark.hadoop.fs.s3a.secret.key=admin12345 --conf spark.hadoop.fs.s3a.path.style.access=true --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem -i /tmp/partie6_graphx.scala
```

Le script calcule `degrees`, `connectedComponents` et un PageRank pondéré par le nombre de transferts, par groupe hospitalier, et écrit `graphx_metrics` et `graphx_degrees_multigraph`.

**c) Comparaison, anomalies, exports** (`notebooks/partie6_anomalies.ipynb`, 5 cellules) : comparaison des degrés GraphX et GraphFrames, règles d'anomalies R1 à R5, exports Parquet séparés par `hospital_group`, tableau de métriques, image `graphe_ght_nord.png`.

### 8. Paquets Python du conteneur Jupyter

À refaire après chaque recréation du conteneur Jupyter :

```
docker exec urgence-jupyter pip install graphframes==0.6 networkx matplotlib
```

## Organisation du Data Lake (bucket `lake`)

```
bronze/history/                    urgences_history.jsonl
bronze/facilities/                 facilities.json
bronze/urgences_raw/               JSON bruts lus dans Kafka (Partie 4)
silver/urgences_history/           Parquet du batch, partitionné par city (Partie 3)
silver/urgences_clean/             Parquet nettoyé et enrichi, partitionné par city et date (Partie 5)
gold/kpi_facility_10min/           Delta Lake : KPI par établissement et fenêtre de 10 minutes
gold/graph_analysis/
    graph_tables/                  vertices et edges (entrée de GraphX)
    graphx_metrics/                degrés, composante, PageRank, par hospital_group
    graphx_degrees_multigraph/     degrés du multigraphe, pour la comparaison
    facility_metrics/              tableau de métriques par établissement
    anomalies/                     cas inhabituels, par hospital_group
    motifs_chaines/ motifs_boucles/ motifs_multi_admission/
checkpoints/                       checkpoints Structured Streaming et GraphFrames
```

## Vérifications et preuves

- **Contenu du lake** : console MinIO (http://localhost:9001, bucket `lake`).
- **Offsets Kafka** et groupes consommateurs :
  ```
  docker exec urgence-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic urgences
  docker exec urgence-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
  ```
- **Historique Delta** : `spark.sql("DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_facility_10min/`")` (cellule dédiée de `partie5.ipynb`).
- **Offsets du checkpoint** : `spark.read.text("s3a://lake/checkpoints/silver_urgences_clean/offsets/*")`.
- **Spark UI** : Master http://localhost:8080 (2 Workers actifs), application http://localhost:4040 (DAG et stages).

## Choix techniques et limites

- **Cluster réduit** : Workers et Driver limités à 1 Go, 2 cœurs au total, pour tenir dans 8 Go de RAM. Les requêtes streaming sont lancées une ou deux à la fois.
- **Architecture en couches** : les fenêtres de la Partie 5 lisent le Silver (déjà dédoublonné) plutôt que Kafka, ce qui évite d'enchaîner dédoublonnage et agrégation dans une même requête, limité en mode `update`, et permet de traiter l'arriéré sans attendre l'avancée du watermark.
- **Exactly-once** : source rejouable (Kafka), checkpoint, sink fichier transactionnel (Parquet avec `_spark_metadata`, Delta). Spark ne publie pas ses offsets dans Kafka : `kafka-consumer-groups.sh` n'affiche donc pas de retard pour ce traitement, le checkpoint étant la source de vérité.
- **Fenêtre de session** : seul le mode `append` est accepté par Spark ; une session n'est publiée qu'une fois le watermark dépassé.
- **Graphe** : un service est un département dans un établissement (`D-<facility_id>-<département>`), il hérite du `hospital_group` de son établissement. Les identifiants `P-`, `F-`, `D-` évitent toute collision entre types de sommets.
- **PageRank** : le `pageRank` natif de GraphX ignore les poids des arêtes ; une version pondérée par le nombre de transferts est calculée en plus. Les métriques par groupe portent sur les transferts internes au groupe.
- **Anomalies** : seuils explicites (≥ 4 transferts par patient, boucle A→B→A pour un même patient, transfert entre groupes vers un non-CHU, part de transferts reçus du même groupe, degré supérieur à la moyenne plus deux écarts-types). Les données étant synthétiques et assez uniformes, très peu de cas ressortent ; la règle sur la part de transferts du groupe signale surtout les CHU, qui reçoivent par construction des transferts des autres groupes. La centralité décrit la structure du réseau, pas un dysfonctionnement.
- **Temps d'exécution** : les mesures GraphX (`spark-shell`, `local[2]`) et GraphFrames (cluster) ne sont pas strictement comparables.
- Identifiants MinIO en clair : usage pédagogique local uniquement.
- Le client `mc` n'est plus disponible en image officielle : le contenu du bucket est vérifié via la console MinIO.

## Dépannage

| Symptôme | Cause et remède |
|---|---|
| `403 Forbidden` sur `s3a://` | Clés MinIO incorrectes dans la SparkSession ; redémarrer le kernel après correction. |
| Micro-batchs lents ou vides | Cœurs saturés (une seule application Spark à la fois) ou producteur arrêté ; tuer l'application sur http://localhost:8080 et relancer le kernel. |
| `NoBrokersAvailable` côté producteur | Utiliser `--bootstrap-servers localhost:29092` depuis la machine hôte. |
| `OutOfMemoryError` du driver | Arrêter les requêtes et sessions inutiles, éviter `connectedComponents()` dans une session déjà chargée. |
| `ModuleNotFoundError: graphframes` | Réinstaller `graphframes==0.6` dans le conteneur Jupyter (étape 8). |
| `facilities` ne contient qu'une ligne | Retirer `.option("multiLine", True)` : le fichier est en JSONL. |
