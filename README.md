# Real-time Banking Transactions — Medallion Pipeline

This repository is a starter scaffold for a real-time data pipeline for a banking transactions product (inventory, sales, purchase orders, etc.) using a medallion architecture (bronze/raw → silver/clean → gold/aggregated). Data is ingested from real-time sources (Kafka) and persisted; transformations are orchestrated by Airflow; artifacts can be pushed to AWS and consumed by BI tools such as Tableau.

Quick contents

- `src/ingest/kafka_consumer.py` — simple Kafka consumer writing raw messages
- `src/transform/silver_transform.py` — basic raw → silver transform
- `src/transform/gold_transform.py` — simple aggregation to gold
- `dags/medallion_dag.py` — Airflow DAG to orchestrate the steps
- `Dockerfile`, `docker-compose.yml` — local dev services (Kafka, MinIO)
- `.github/workflows/ci.yml` — CI to build Docker image

Prerequisites

- Docker & Docker Compose
- Python 3.9+
- (Optional) AWS CLI and credentials for pushing data to S3

Quickstart (local dev)

1. Build the app image:

```bash
docker build -t club-intel-app:dev .
```

2. Start local infra (Kafka + MinIO):

```bash
docker-compose up -d
```

3. Run the consumer locally (example):

```bash
python src/ingest/kafka_consumer.py --bootstrap localhost:9092 --topic transactions_raw --raw-dir data/raw
```

4. Run transforms locally:

```bash
python src/transform/silver_transform.py --raw-dir data/raw --silver-dir data/silver
python src/transform/gold_transform.py --silver-dir data/silver --gold-dir data/gold
```

Airflow

Drop `dags/medallion_dag.py` into your Airflow `dags` folder and configure connections/environment variables. The DAG demonstrates orchestration using `BashOperator` calling the transform scripts.

Next steps

- Hook transforms to AWS S3 (via `boto3`) and register datasets for Tableau
- Replace local files with MinIO or S3 as the raw layer
- Harden error handling, retries, schema evolution (Avro/Confluent Schema Registry)

License: MIT
