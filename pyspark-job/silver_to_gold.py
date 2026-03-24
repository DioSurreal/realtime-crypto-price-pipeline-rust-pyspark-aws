import os

from dotenv import load_dotenv
from great_expectations.dataset import SparkDFDataset
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, dayofmonth, from_json, lit, month, to_date, year
from pyspark.sql.types import DoubleType, StructField, StructType, TimestampType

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

spark = (
    SparkSession.builder.appName("CryptoPriceSilverToGold")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )
    .config("spark.sql.caseSensitive", "true")
    .config("spark.hadoop.fs.s3a.access.key", get_env_clean("AWS_ACCESS_KEY_ID"))
    .config("spark.hadoop.fs.s3a.secret.key", get_env_clean("AWS_SECRET_ACCESS_KEY"))
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{get_env_clean('AWS_REGION')}.amazonaws.com")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

bucket_name = get_env_clean("AWS_S3_BUCKET")
input_path = get_env_clean("SILVER_OUTPUT_PATH", f"s3a://{bucket_name}/silver/btc_eth_joined")
output_path = get_env_clean("GOLD_OUTPUT_PATH", f"s3a://{bucket_name}/gold/btc_eth_metrics_1min")
checkpoint_path = get_env_clean(
    "GOLD_CHECKPOINT_PATH", f"s3a://{bucket_name}/checkpoints/gold_btc_eth_metrics_1min"
)
run_mode = get_env_clean("GOLD_RUN_MODE", "stream").lower()
watermark_delay = get_env_clean("GOLD_WATERMARK_DELAY", "10 seconds")
kafka_bootstrap = get_env_clean("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
silver_topic = get_env_clean("KAFKA_SILVER_TOPIC", "crypto-silver")

silver_schema = StructType(
    [
        StructField("event_timestamp", TimestampType(), True),
        StructField("btc_usd", DoubleType(), True),
        StructField("btc_thb", DoubleType(), True),
        StructField("eth_usd", DoubleType(), True),
        StructField("eth_thb", DoubleType(), True),
        StructField("eth_btc_ratio", DoubleType(), True),
        StructField("processed_at", TimestampType(), True),
    ]
)


def build_gold_records(df_silver):
    return (
        df_silver.select(
            col("event_timestamp").alias("time_start"),
            col("event_timestamp").alias("time_end"),
            lit("BTCUSDT").alias("btc_symbol"),
            lit("ETHUSDT").alias("eth_symbol"),
            col("btc_usd"),
            col("eth_usd"),
            col("btc_thb"),
            col("eth_thb"),
            col("eth_btc_ratio"),
            lit(1).alias("record_count"),
            current_timestamp().alias("processed_at"),
        )
        .filter(
            col("time_start").isNotNull()
            & col("time_end").isNotNull()
            & col("btc_usd").isNotNull()
            & col("eth_usd").isNotNull()
            & col("btc_thb").isNotNull()
            & col("eth_thb").isNotNull()
            & col("eth_btc_ratio").isNotNull()
            & col("processed_at").isNotNull()
        )
        .withColumn("event_date", to_date(col("time_start")))
        .withColumn("year", year(col("time_start")))
        .withColumn("month", month(col("time_start")))
        .withColumn("day", dayofmonth(col("time_start")))
        .filter(
            col("event_date").isNotNull()
            & col("year").isNotNull()
            & col("month").isNotNull()
            & col("day").isNotNull()
        )
    )


def validate_with_gx(df_gold):
    gx_df = SparkDFDataset(df_gold)
    failed_rules = []

    expectations = [
        (
            "time_start not null",
            gx_df.expect_column_values_to_not_be_null("time_start"),
        ),
        (
            "time_end not null",
            gx_df.expect_column_values_to_not_be_null("time_end"),
        ),
        (
            "btc_symbol must be BTCUSDT",
            gx_df.expect_column_values_to_be_in_set("btc_symbol", ["BTCUSDT"]),
        ),
        (
            "eth_symbol must be ETHUSDT",
            gx_df.expect_column_values_to_be_in_set("eth_symbol", ["ETHUSDT"]),
        ),
        (
            "btc_usd > 0",
            gx_df.expect_column_values_to_be_between("btc_usd", min_value=0, strict_min=True),
        ),
        (
            "btc_usd not null",
            gx_df.expect_column_values_to_not_be_null("btc_usd"),
        ),
        (
            "eth_usd > 0",
            gx_df.expect_column_values_to_be_between("eth_usd", min_value=0, strict_min=True),
        ),
        (
            "eth_usd not null",
            gx_df.expect_column_values_to_not_be_null("eth_usd"),
        ),
        (
            "eth_btc_ratio >= 0",
            gx_df.expect_column_values_to_be_between("eth_btc_ratio", min_value=0, strict_min=False),
        ),
        (
            "eth_btc_ratio not null",
            gx_df.expect_column_values_to_not_be_null("eth_btc_ratio"),
        ),
        (
            "btc_thb > 0",
            gx_df.expect_column_values_to_be_between("btc_thb", min_value=0, strict_min=True),
        ),
        (
            "btc_thb not null",
            gx_df.expect_column_values_to_not_be_null("btc_thb"),
        ),
        (
            "eth_thb > 0",
            gx_df.expect_column_values_to_be_between("eth_thb", min_value=0, strict_min=True),
        ),
        (
            "eth_thb not null",
            gx_df.expect_column_values_to_not_be_null("eth_thb"),
        ),
    ]

    for label, result in expectations:
        if not result.get("success", False):
            failed_rules.append(label)

    if failed_rules:
        raise ValueError("Great Expectations failed: " + "; ".join(failed_rules))


if run_mode == "stream":
    kafka_silver_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", silver_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    df_silver_stream = (
        kafka_silver_df.selectExpr("CAST(value AS STRING) AS raw_json")
        .select(from_json(col("raw_json"), silver_schema).alias("data"))
        .select("data.*")
        .filter(col("event_timestamp").isNotNull())
        .filter(
            col("btc_usd").isNotNull()
            & col("eth_usd").isNotNull()
            & col("btc_thb").isNotNull()
            & col("eth_thb").isNotNull()
            & col("eth_btc_ratio").isNotNull()
        )
        .withWatermark("event_timestamp", watermark_delay)
    )

    df_gold_stream = build_gold_records(df_silver_stream)

    def validate_and_write(batch_df, _batch_id):
        if batch_df.rdd.isEmpty():
            return
        validate_with_gx(batch_df)
        batch_df.write.mode("append").partitionBy("year", "month", "day").parquet(output_path)

    query = (
        df_gold_stream.writeStream.outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .foreachBatch(validate_and_write)
        .trigger(processingTime="1 minute")
        .start()
    )

    print(f"Streaming query started from Kafka topic={silver_topic}")
    print(f"Gold output path={output_path}")
    print(f"checkpointLocation={checkpoint_path}")
    query.awaitTermination()
else:
    df_silver = spark.read.schema(silver_schema).parquet(input_path)
    df_gold = build_gold_records(df_silver).orderBy("time_start")

    print("Running Great Expectations checks...")
    validate_with_gx(df_gold)

    print("Data quality passed. Writing Gold data...")
    df_gold.show(truncate=False)
    df_gold.write.mode("append").partitionBy("year", "month", "day").parquet(output_path)
    print(f"Gold Data saved to: {output_path}")

spark.stop()
