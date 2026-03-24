# Realtime Crypto Lakehouse Pipeline (Rust + Kafka + PySpark + AWS S3)

Production-style realtime data pipeline for BTC/ETH prices from Binance using Medallion architecture.

Data flow:
1. Rust ingestor consumes Binance WebSocket (`btcusdt`, `ethusdt`) asynchronously.
2. Rust publishes normalized JSON to Kafka topic `crypto-raw`.
3. `bronze_to_silver.py` consumes `crypto-raw`, parses schema, applies watermark/window, computes:
   - `btc_usd`, `eth_usd`
   - `btc_thb`, `eth_thb`
   - `eth_btc_ratio`
4. Bronze raw JSON is written to S3.
5. Silver enriched records are written to Kafka topic `crypto-silver`.
6. `silver_to_gold.py` consumes `crypto-silver`, validates with Great Expectations, writes Gold parquet to S3.

## Current Project Status

Working now:
- S3 Bronze writes.
- Kafka Silver writes.
- S3 Gold writes.
- Great Expectations checks in Gold step.

Known operational caveat:
- Silver S3 file sink can be sensitive to checkpoint/path reuse and long-running state consistency.
- Recommended practice is unique checkpoint/output path per run when debugging.

## Architecture

![Data Flow](images/data_flow.png)

Runtime services from `docker-compose.yaml`:
- `kafka`, `zookeeper`
- `spark-master`, `spark-worker`
- `pyspark-notebook`

## Repository Layout

```text
.
|- ingestor-rust/
|  \- src/main.rs                    # Binance -> Kafka producer (async tasks)
|- pyspark-job/
|  |- bronze_to_silver.py            # Kafka raw -> Bronze S3 + Silver Kafka (+ optional Silver S3)
|  \- silver_to_gold.py              # Kafka silver -> GX checks -> Gold S3
|- dags/
|  \- bronze_to_gold_pipeline.py     # Optional orchestration artifact
|- app.py                            # Streamlit dashboard (consumer view)
|- docker-compose.yaml
|- Dockerfile
\- main.tf                           # Terraform for S3 resources
```

## Prerequisites

- Docker Desktop
- Rust toolchain (`cargo`)
- AWS credentials with S3 permissions
- Optional: Terraform

## Environment Variables

Create root `.env`:

```env
AWS_ACCESS_KEY_ID=YOUR_KEY
AWS_SECRET_ACCESS_KEY=YOUR_SECRET
AWS_S3_BUCKET=your-bucket
AWS_REGION=ap-southeast-1

INGEST_INTERVAL_SEC=3
```

Important:
- Keep `.env` as UTF-8 without hidden carriage artifacts.
- Scripts now sanitize env values, but clean `.env` is still recommended.

## Run End-to-End

### 1) Start Infra

```bash
docker compose up -d --build
```

UIs:
- Spark Master: `http://localhost:8081`
- Jupyter: `http://localhost:8888`

### 2) Start Rust Ingestor

```bash
cd ingestor-rust
cargo run
```

Expected logs:
- `Connected to binance btcusdt`
- `Connected to binance ethusdt`

### 3) Start Bronze -> Silver Stream

Recommended stable debug run:
- Checkpoint on local filesystem.
- Output to S3.
- Silver S3 sink explicitly enabled.

```bash
docker compose exec -d pyspark-notebook bash -lc "
cd /home/jovyan/work &&
set -a && source .env && set +a &&
export PYTHONUNBUFFERED=1 \
KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
KAFKA_SOURCE_TOPIC=crypto-raw \
KAFKA_SILVER_TOPIC=crypto-silver \
KAFKA_STARTING_OFFSETS=latest \
ENABLE_SILVER_S3_SINK=true \
ENABLE_GOLD_FROM_BRONZE=false \
BRONZE_OUTPUT_PATH=s3a://$AWS_S3_BUCKET/bronze/crypto_stream \
SILVER_OUTPUT_PATH=s3a://$AWS_S3_BUCKET/silver/btc_eth_joined \
CHECKPOINT_ROOT=file:///tmp/checkpoints_b2s_$(date +%s) &&
python bronze_to_silver.py > /tmp/bronze_to_silver.log 2>&1
"
```

Monitor:

```bash
docker compose exec pyspark-notebook bash -lc "tail -f /tmp/bronze_to_silver.log"
```

### 4) Start Silver -> Gold Stream

```bash
docker compose exec -d pyspark-notebook bash -lc "
cd /home/jovyan/work &&
set -a && source .env && set +a &&
export PYTHONUNBUFFERED=1 \
KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
KAFKA_SILVER_TOPIC=crypto-silver \
GOLD_RUN_MODE=stream \
GOLD_WATERMARK_DELAY='10 seconds' \
GOLD_OUTPUT_PATH=s3a://$AWS_S3_BUCKET/gold/btc_eth_metrics_1min \
GOLD_CHECKPOINT_PATH=file:///tmp/checkpoints_s2g_$(date +%s) &&
python silver_to_gold.py > /tmp/silver_to_gold.log 2>&1
"
```

Monitor:

```bash
docker compose exec pyspark-notebook bash -lc "tail -f /tmp/silver_to_gold.log"
```

## Show Results (Verification Commands)

### Kafka offsets

Raw:

```bash
docker compose exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic crypto-raw --time -1
```

Silver:

```bash
docker compose exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic crypto-silver --time -1
```

### Peek messages

```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic crypto-raw --max-messages 5
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic crypto-silver --max-messages 5
```

### Verify S3 objects from container

```bash
docker compose exec pyspark-notebook python -c "
from dotenv import dotenv_values; import boto3
cfg=dotenv_values('/home/jovyan/work/.env')
s3=boto3.client('s3',region_name=str(cfg['AWS_REGION']).strip(),aws_access_key_id=str(cfg['AWS_ACCESS_KEY_ID']).strip(),aws_secret_access_key=str(cfg['AWS_SECRET_ACCESS_KEY']).strip())
bucket=str(cfg['AWS_S3_BUCKET']).strip()
for p in ['bronze/crypto_stream/','silver/btc_eth_joined/','gold/btc_eth_metrics_1min/']:
  r=s3.list_objects_v2(Bucket=bucket,Prefix=p,MaxKeys=5)
  print(p,'=>',r.get('KeyCount',0))
"
```

## Great Expectations Rules in Gold

Applied in `silver_to_gold.py`:
- `time_start` not null
- `time_end` not null
- `btc_symbol` must be `BTCUSDT`
- `eth_symbol` must be `ETHUSDT`
- `btc_usd > 0`
- `eth_usd > 0`
- `eth_btc_ratio >= 0`
- `btc_thb > 0`
- `eth_thb > 0`

If any rule fails, micro-batch write fails fast.

## Troubleshooting

`crypto-silver` not increasing:
- Ensure Rust ingestor is running.
- Check `crypto-raw` offset first.
- Ensure `KAFKA_BOOTSTRAP_SERVERS=kafka:29092` for Spark jobs inside Docker.

Spark stream ends with state/checkpoint errors:
- Start with a fresh checkpoint path every rerun.
- Avoid reusing incompatible checkpoint from previous query shape.

S3 write fails with URI/region issues:
- Verify `AWS_REGION` and credentials.
- Avoid malformed `.env`.
- Env values are sanitized in code, but validate source file anyway.

Silver S3 empty while Gold exists:
- Gold can still be fed from `crypto-silver`.
- Enable Silver S3 sink with `ENABLE_SILVER_S3_SINK=true`.
- Use fresh `CHECKPOINT_ROOT` and optionally fresh `SILVER_OUTPUT_PATH`.

## Security Notes

- Do not commit real AWS keys to git.
- Rotate keys immediately if exposed.
- Add local secret files to `.gitignore`.

## Demo Checklist

1. `cargo run` shows Binance connected for both symbols.
2. `crypto-raw` offsets increase.
3. `bronze_to_silver.py` logs show startup config.
4. `crypto-silver` offsets increase.
5. `silver_to_gold.py` logs show streaming query started.
6. S3 has objects under Bronze and Gold.
7. Silver S3 confirmed with explicit `ENABLE_SILVER_S3_SINK=true` run.
