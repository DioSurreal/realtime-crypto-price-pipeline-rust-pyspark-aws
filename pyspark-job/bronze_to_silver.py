import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    expr,
    from_json,
    window,
)
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

load_dotenv()

def get_env_clean(key: str, default: str | None = None) -> str | None:
    value = os.getenv(key, default)
    if value is None:
        return None
    return value.replace("\r", "").strip()

required_env = ["AWS_S3_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"]
missing_env = [key for key in required_env if not get_env_clean(key)]
if missing_env:
    raise ValueError(f"Missing required env vars: {', '.join(missing_env)}")

bucket_name = get_env_clean("AWS_S3_BUCKET")
aws_region = get_env_clean("AWS_REGION")
kafka_bootstrap = get_env_clean("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
source_topic = get_env_clean("KAFKA_SOURCE_TOPIC", "crypto-raw")
silver_topic = get_env_clean("KAFKA_SILVER_TOPIC", "crypto-silver")
gold_topic = get_env_clean("KAFKA_GOLD_TOPIC", "crypto-gold")
starting_offsets = get_env_clean("KAFKA_STARTING_OFFSETS", "latest")
usd_thb_rate = float(get_env_clean("USD_THB_RATE", "32.79"))

bronze_path = get_env_clean("BRONZE_OUTPUT_PATH", f"s3a://{bucket_name}/bronze/crypto_stream")
silver_path = get_env_clean("SILVER_OUTPUT_PATH", f"s3a://{bucket_name}/silver/btc_eth_joined")
checkpoint_root = get_env_clean("CHECKPOINT_ROOT", f"s3a://{bucket_name}/checkpoints")
enable_silver_s3_sink = get_env_clean("ENABLE_SILVER_S3_SINK", "false").lower() == "true"
enable_gold_from_bronze = get_env_clean("ENABLE_GOLD_FROM_BRONZE", "false").lower() == "true"

spark = (
    SparkSession.builder.appName("CryptoBronzeToSilverStreaming")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )
    .config("spark.sql.shuffle.partitions", get_env_clean("SPARK_SHUFFLE_PARTITIONS", "4"))
    .config("spark.hadoop.fs.s3a.access.key", get_env_clean("AWS_ACCESS_KEY_ID"))
    .config("spark.hadoop.fs.s3a.secret.key", get_env_clean("AWS_SECRET_ACCESS_KEY"))
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{aws_region}.amazonaws.com")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType(
    [
        StructField("symbol", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("exchange", StringType(), True),
        StructField("event_time", LongType(), True),
        StructField("ingest_time", LongType(), True),
    ]
)

# 1) Consume from Kafka as streaming micro-batches
kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap)
    .option("subscribe", source_topic)
    .option("startingOffsets", starting_offsets)
    .option("failOnDataLoss", "false")
    .load()
)

# Raw Bronze stream: keep the original JSON string from ingestor.
raw_bronze_df = kafka_df.selectExpr("CAST(value AS STRING) AS raw_json")

# 2) Schema enforcement: parse JSON string with explicit types
parsed_df = (
    raw_bronze_df.selectExpr("raw_json")
    .select(from_json(col("raw_json"), schema).alias("data"))
    .select("data.*")
    .filter(col("symbol").isNotNull() & col("price").isNotNull() & col("event_time").isNotNull())
    .withColumn("event_timestamp", expr("to_timestamp(from_unixtime(event_time / 1000.0))"))
    .withColumn("processed_at", current_timestamp())
    .filter(col("event_timestamp").isNotNull())
)

# 3) Time management + symbol-aware aggregation on a single stream
# Using one stream avoids strict stream-stream time alignment failures.
windowed_prices = (
    parsed_df.withWatermark("event_timestamp", "10 seconds")
    .groupBy(window(col("event_timestamp"), "10 seconds", "5 seconds"))
    .agg(
        expr("avg(CASE WHEN symbol = 'BTCUSDT' THEN price END) as btc_usd"),
        expr("avg(CASE WHEN symbol = 'ETHUSDT' THEN price END) as eth_usd"),
        expr("max(CASE WHEN symbol = 'BTCUSDT' THEN event_timestamp END) as btc_event_timestamp"),
        expr("max(CASE WHEN symbol = 'ETHUSDT' THEN event_timestamp END) as eth_event_timestamp"),
    )
)

# 4) Stateful transform: enrich + ratio
silver_df = (
    windowed_prices
    .select(
        expr("greatest(btc_event_timestamp, eth_event_timestamp)").alias("event_timestamp"),
        col("btc_usd"),
        (col("btc_usd") * usd_thb_rate).alias("btc_thb"),
        col("eth_usd"),
        (col("eth_usd") * usd_thb_rate).alias("eth_thb"),
        (col("eth_usd") / col("btc_usd")).alias("eth_btc_ratio"),
        current_timestamp().alias("processed_at"),
    )
    .filter(
        col("event_timestamp").isNotNull()
        & col("btc_usd").isNotNull()
        & col("btc_thb").isNotNull()
        & col("eth_usd").isNotNull()
        & col("eth_thb").isNotNull()
        & col("eth_btc_ratio").isNotNull()
        & col("processed_at").isNotNull()
    )
)

# 5) Aggregation for Gold stream
ratio_agg_df = (
    silver_df.withWatermark("event_timestamp", "10 seconds")
    .groupBy(window(col("event_timestamp"), "30 seconds"))
    .agg(expr("avg(eth_btc_ratio) as avg_eth_btc_ratio"))
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("avg_eth_btc_ratio"),
        current_timestamp().alias("processed_at"),
    )
    .filter(col("window_start").isNotNull() & col("window_end").isNotNull())
)

# 6) Multi-sinking
bronze_query = (
    raw_bronze_df.writeStream.format("json")
    .outputMode("append")
    .option("path", bronze_path)
    .option("checkpointLocation", f"{checkpoint_root}/bronze_crypto_stream")
    .start()
)

if enable_silver_s3_sink:
    silver_query = (
        silver_df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", silver_path)
        .option("checkpointLocation", f"{checkpoint_root}/btc_eth_joined")
        .start()
    )

silver_to_kafka_df = silver_df.selectExpr(
    "CAST(event_timestamp AS STRING) AS key",
    "to_json(named_struct('event_timestamp', event_timestamp, 'btc_usd', btc_usd, "
    "'btc_thb', btc_thb, 'eth_usd', eth_usd, 'eth_thb', eth_thb, "
    "'eth_btc_ratio', eth_btc_ratio, 'processed_at', processed_at)) AS value",
)

silver_kafka_query = (
    silver_to_kafka_df.writeStream.format("kafka")
    .outputMode("append")
    .option("kafka.bootstrap.servers", kafka_bootstrap)
    .option("topic", silver_topic)
    .option("checkpointLocation", f"{checkpoint_root}/silver_to_kafka")
    .start()
)

if enable_gold_from_bronze:
    gold_to_kafka_df = ratio_agg_df.selectExpr(
        "CAST(window_start AS STRING) AS key",
        "to_json(named_struct('window_start', window_start, 'window_end', window_end, "
        "'avg_eth_btc_ratio', avg_eth_btc_ratio, 'processed_at', processed_at)) AS value",
    )

    gold_query = (
        gold_to_kafka_df.writeStream.format("kafka")
        .outputMode("append")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("topic", gold_topic)
        .option("checkpointLocation", f"{checkpoint_root}/gold_ratio_kafka")
        .start()
    )

print("Streaming started:")
print(f"- source topic: {source_topic}")
print(f"- bronze sink: {bronze_path}")
print(f"- silver sink: {silver_path}")
print(f"- silver topic: {silver_topic}")
print(f"- gold topic: {gold_topic}")
print(f"- usd_thb_rate: {usd_thb_rate}")
print(f"- enable_silver_s3_sink: {enable_silver_s3_sink}")
print(f"- enable_gold_from_bronze: {enable_gold_from_bronze}")

spark.streams.awaitAnyTermination()
