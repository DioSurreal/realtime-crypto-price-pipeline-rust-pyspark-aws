# Crypto Lakehouse Pipeline (Rust + Spark + Airflow + AWS S3)

An end-to-end, production-style data engineering project for streaming cryptocurrency trade data into a cloud data lakehouse using a Medallion architecture (Bronze, Silver, Gold).

This project demonstrates practical distributed data engineering skills across:
- real-time ingestion (Rust + WebSocket)
- distributed processing (Spark cluster)
- workflow orchestration (Airflow)
- cloud storage and lakehouse layering (AWS S3)
- reproducible local infra (Docker Compose)

## What This Project Proves

This is not a toy notebook pipeline. It showcases full-stack data engineering capabilities:
- Designing a multi-service data platform using Dockerized micro-environments
- Building resilient ingestion in Rust (async WebSocket + S3 writes)
- Implementing Spark-based transformations with schema control and partition strategy
- Orchestrating multi-stage ETL with Airflow DAGs, retries, scheduling, and runtime validation
- Handling real-world pipeline failures (dependency mismatch, Spark client/server compatibility, Java runtime requirements)
- Shipping infrastructure as code with Terraform for S3 lake bootstrap

## Architecture

![Data Flow](images/data_flow.png)

### Layers
- `Bronze` (raw): JSON trade events stored in S3
- `Silver` (clean): typed, deduplicated, partitioned Parquet
- `Gold` (curated): 1-minute aggregated metrics for analytics

### Runtime Components
- **Orchestration**: Apache Airflow (`airflow-webserver`, `airflow-scheduler`)
- **Compute**: Spark Standalone (`spark-master`, `spark-worker`)
- **Storage**: AWS S3 lake (`bronze/`, `silver/`, `gold/`, `checkpoints/`)
- **Ingestion**: Rust service reading Binance stream and writing raw events to S3
- **Interactive/EDA**: Jupyter PySpark notebook container

## Tech Stack

- **Languages**: Rust, Python, SQL
- **Orchestration**: Apache Airflow 2.10
- **Processing**: Apache Spark 3.5.1, PySpark
- **Cloud**: AWS S3
- **Infra**: Docker, Docker Compose, Terraform
- **Data tooling**: PyAthena, Pandas, NumPy, scikit-learn (in notebook image)

## Repository Structure

```text
.
├── dags/
│   └── bronze_to_gold_pipeline.py     # Airflow DAG (hourly)
├── pyspark-job/
│   ├── bronze_to_silver.py            # Bronze -> Silver transformation
│   └── silver_to_gold.py              # Silver -> Gold aggregation + DQ checks
├── ingestor-rust/
│   ├── src/main.rs                    # Binance WS -> S3 Bronze ingestor
│   └── src/config/config.rs           # Runtime config loader
├── docker-compose.yaml                # Airflow + Spark + Postgres + Notebook
├── Dockerfile.airflow                 # Custom Airflow image (Java runtime)
├── Dockerfile                         # Custom notebook image (data libraries)
├── main.tf                            # Terraform for S3 bucket/layers
└── py-athena/
    └── py_athena.py                   # Athena query helper
```

## Prerequisites

- Docker Desktop
- Rust toolchain (`cargo`)
- AWS credentials with S3 permissions
- (Optional) Terraform

## Environment Variables

Create `.env` at repository root.

Minimum required:

```env
AWS_S3_BUCKET=your-bucket-name
AWS_ACCESS_KEY_ID=your-access-key
AWS_SECRET_ACCESS_KEY=your-secret-key
AWS_REGION=ap-southeast-1

BINANCE_WS_URL=wss://stream.binance.com:9443/ws
CRYPTO_SYMBOL=btcusdt
INGEST_INTERVAL_SEC=3
S3_BRONZE_PREFIX=bronze

GOLD_RUN_MODE=batch
GOLD_WATERMARK_DELAY=10 minutes
```

## How To Run (End-to-End)

### 1. Start platform services

```bash
docker compose up -d --build
```

Services:
- Airflow UI: `http://localhost:8080`
- Spark Master UI: `http://localhost:8081`
- Jupyter: `http://localhost:8888`

### 2. Initialize Airflow Spark connection

DAG tasks use connection id: `spark_main`.

```bash
docker compose exec airflow-webserver bash -lc "airflow connections add spark_main --conn-type spark --conn-host spark://spark-master --conn-port 7077"
```

### 3. Start Rust ingestion (Bronze writer)

```bash
cd ingestor-rust
cargo run
```

This continuously writes Binance trade events to:
- `s3://<AWS_S3_BUCKET>/bronze/...`

### 4. Run Airflow pipeline

Open Airflow UI:
1. Find DAG `bronze_to_gold_pipeline`
2. Unpause DAG
3. Trigger manually (or wait for hourly schedule)

Pipeline order:
- `precheck_runtime_env`
- `bronze_to_silver`
- `silver_to_gold`

### 5. Verify output in S3

Expected objects:
- `silver/btc_prices/event_date=.../*.parquet`
- `gold/btc_metrics_1min/symbol=BTCUSDT/year=.../month=.../day=.../*.parquet`

## Terraform (Optional S3 Bootstrap)

If you want to provision a new lake bucket and folder prefixes:

```bash
terraform init
terraform apply
```

This creates:
- S3 bucket
- `bronze/`, `silver/`, `gold/`, `checkpoints/` prefixes

## Data Quality Strategy

`silver_to_gold.py` includes runtime validation gates before writing Gold output:
- null checks
- non-positive price checks
- negative trade count checks
- allowed symbol checks

If checks fail, the task fails fast to protect downstream analytics quality.

## Operational Notes

- Airflow image includes Java runtime (`Dockerfile.airflow`) to support Spark submit execution.
- Spark client/server versions are pinned for compatibility (`pyspark==3.5.1`, Spark cluster `3.5.1`).
- DAG schedule is hourly (`@hourly`) with `catchup=False` and retries enabled.

## Common Troubleshooting

- `ModuleNotFoundError: great_expectations`
  - Current pipeline uses native PySpark DQ checks. No GX dependency required for DAG execution.

- `JAVA_HOME is not set` or `java: command not found`
  - Rebuild Airflow image: `docker compose up -d --build`

- `All masters are unresponsive` + `InvalidClassException`
  - Spark version mismatch. Ensure Airflow PySpark version matches cluster version.

- DAG not visible in Airflow UI
  - Clear UI filters (`status`, `lastrun`, `tags`) and confirm DAG is unpaused.

## Roadmap

- Add alert callbacks (Slack/LINE) on task failures
- Add metadata catalog integration (Glue/Athena table automation)
- Add CI checks for DAG parsing and PySpark script validation
- Add unit/integration tests for transformation logic

---

If you are hiring for data engineering, this repository demonstrates practical ownership across ingestion, distributed compute, orchestration, cloud storage, and production debugging under real constraints.
