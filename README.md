# UrgenceNet.ma : pipeline Big Data (Jalon 1)

Projet Écosystème Big Data 2, EMSI 5ème année, 2026-2027.
Jalon 1 : Parties 1 à 3 (cluster, RDD, DataFrames). Les Parties 4 à 6 (streaming, graphes) seront ajoutées au Jalon 2.

## Versions utilisées

| Composant | Version |
|---|---|
| Docker / Compose | 29.2.1 / v5.0.2 |
| Spark (Master + 2 Workers) | 3.5.3 (`apache/spark:3.5.3-python3`) |
| Kafka (mode KRaft) | 3.9.0 (`apache/kafka:3.9.0`) |
| MinIO | `cgr.dev/chainguard/minio:latest` (images officielles retirées) |
| JupyterLab | 4.2.5 (image construite depuis `jupyter/Dockerfile`) |
| Connecteur S3 | `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` |

## Structure

```
docker-compose.yml   services Docker
jupyter/Dockerfile   image Jupyter + PySpark
producer/            producer.py (générateur de données)
data/                données générées (non versionnées)
notebooks/           partie1.ipynb, partie2.ipynb, partie3.ipynb
graphx/              code Scala (Partie 6, Jalon 2)
```

## Lancer le projet

Prérequis : Docker Desktop (8 Go de RAM minimum ; limiter WSL2 à 5 Go dans `.wslconfig`).

1. Démarrer les services (Kafka n'est utile qu'à partir de la Partie 4) :
   ```
   docker compose up -d --build minio spark-master spark-worker-1 spark-worker-2 jupyter
   ```
2. Interfaces : Spark Master http://localhost:8080 (2 Workers attendus), MinIO http://localhost:9001 (`admin` / `admin12345`), Jupyter http://localhost:8888, Spark UI http://localhost:4040.
3. Dans MinIO, créer le bucket `lake`.
4. Créer le topic Kafka (3 partitions) :
   ```
   docker compose up -d kafka
   docker exec urgence-kafka /opt/kafka/bin/kafka-topics.sh --create --topic urgences --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
   ```
5. Générer l'historique (50 000 événements, reproductible) :
   ```
   docker exec urgence-jupyter python3 /workspace/producer/producer.py --mode file --n 50000 --output /workspace/data/urgences_history.jsonl --facilities /workspace/data/facilities.json --start-time 2026-11-01T00:00:00Z
   ```
6. Déposer dans MinIO (console web) : `data/urgences_history.jsonl` dans `lake/bronze/history/` et `data/facilities.json` dans `lake/bronze/facilities/`.
7. Exécuter dans l'ordre `notebooks/partie1.ipynb`, `partie2.ipynb`, `partie3.ipynb`. Un seul notebook doit tenir une SparkSession à la fois (2 cœurs disponibles) : arrêter la session (`spark.stop()`) avant d'ouvrir le suivant.

## Remarques

- Les Workers et le Driver sont limités à 1 Go pour tenir dans 8 Go de RAM.
- Le premier démarrage de Spark télécharge le connecteur S3 (environ 250 Mo).
- Identifiants MinIO en clair : usage pédagogique local uniquement.
- Le client `mc` n'est plus disponible en image officielle : le contenu du bucket est vérifié via la console MinIO.