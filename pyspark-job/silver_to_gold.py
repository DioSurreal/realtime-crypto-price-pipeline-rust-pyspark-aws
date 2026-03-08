import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, dayofmonth, month, sum, to_date, window, year
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

load_dotenv()

required_env = ["AWS_S3_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"]
missing_env = [key for key in required_env if not os.getenv(key)]
if missing_env:
    raise ValueError(f"Missing required env vars: {', '.join(missing_env)}")

spark = (
    SparkSession.builder.appName("CryptoPriceSilverToGold")
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )
    .config("spark.sql.caseSensitive", "true")
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY"))
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{os.getenv('AWS_REGION')}.amazonaws.com")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

bucket_name = os.getenv("AWS_S3_BUCKET")
input_path = f"s3a://{bucket_name}/silver/btc_prices"
output_path = f"s3a://{bucket_name}/gold/btc_metrics_1min"
checkpoint_path = os.getenv(
    "GOLD_CHECKPOINT_PATH", f"s3a://{bucket_name}/checkpoints/gold_btc_metrics_1min"
)
run_mode = os.getenv("GOLD_RUN_MODE", "batch").strip().lower()
watermark_delay = os.getenv("GOLD_WATERMARK_DELAY", "10 minutes")

silver_schema = StructType(
    [
        StructField("symbol", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("price", DecimalType(18, 2), True),
        StructField("quantity", DoubleType(), True),
        StructField("trade_id", LongType(), True),
        StructField("event_date", DateType(), True),
        StructField("ingested_at", TimestampType(), True),
    ]
)


def build_gold_agg(df_silver):
    return (
        df_silver.groupBy(window(col("event_time"), "1 minute"), col("symbol"))
        .agg(
            avg("price").cast(DecimalType(18, 2)).alias("avg_price"),
            sum("quantity").cast(DecimalType(18, 8)).alias("total_quantity"),
            count("trade_id").alias("trade_count"),
        )
        .select(
            col("window.start").alias("time_start"),
            col("symbol"),
            col("avg_price"),
            col("total_quantity"),
            col("trade_count"),
        )
        .withColumn("event_date", to_date(col("time_start")))
        .withColumn("year", year(col("time_start")))
        .withColumn("month", month(col("time_start")))
        .withColumn("day", dayofmonth(col("time_start")))
    )


def validate_gold(df_gold):
    failed_rules = []

    null_avg_price = df_gold.filter(col("avg_price").isNull()).count()
    if null_avg_price > 0:
        failed_rules.append(f"avg_price is null: {null_avg_price} rows")

    non_positive_avg_price = df_gold.filter(col("avg_price") <= 0).count()
    if non_positive_avg_price > 0:
        failed_rules.append(f"avg_price <= 0: {non_positive_avg_price} rows")

    negative_trade_count = df_gold.filter(col("trade_count") < 0).count()
    if negative_trade_count > 0:
        failed_rules.append(f"trade_count < 0: {negative_trade_count} rows")

    invalid_symbol = df_gold.filter(~col("symbol").isin("BTCUSDT")).count()
    if invalid_symbol > 0:
        failed_rules.append(f"symbol not in allowed set: {invalid_symbol} rows")

    if failed_rules:
        raise ValueError("Data quality failed: " + "; ".join(failed_rules))


if run_mode == "stream":
    df_silver_stream = (
        spark.readStream.schema(silver_schema)
        .parquet(input_path)
        .withWatermark("event_time", watermark_delay)
    )
    df_gold_stream = build_gold_agg(df_silver_stream)

    query = (
        df_gold_stream.writeStream.format("parquet")
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("symbol", "year", "month", "day")
        .trigger(processingTime="1 minute")
        .start()
    )

    print(f"Streaming query started. checkpointLocation={checkpoint_path}")
    query.awaitTermination()
else:
    df_silver = spark.read.schema(silver_schema).parquet(input_path)
    df_gold = build_gold_agg(df_silver).orderBy("time_start")

    print("Running data quality checks...")
    validate_gold(df_gold)

    print("Data quality passed. Writing Gold data...")
    df_gold.show(truncate=False)
    df_gold.write.mode("append").partitionBy("symbol", "year", "month", "day").parquet(output_path)
    print(f"Gold Data saved to: {output_path}")

spark.stop()
