import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, avg, sum, count, to_date, year, month, dayofmonth
from pyspark.sql.types import DecimalType, StructType, StructField, StringType, TimestampType, DoubleType, LongType, DateType
from great_expectations.dataset import SparkDFDataset

load_dotenv()

required_env = ["AWS_S3_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"]
missing_env = [key for key in required_env if not os.getenv(key)]
if missing_env:
    raise ValueError(f"Missing required env vars: {', '.join(missing_env)}")

spark = SparkSession.builder \
    .appName("CryptoPriceSilverToGold") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.sql.caseSensitive", "true") \
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY")) \
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{os.getenv('AWS_REGION')}.amazonaws.com") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

bucket_name = os.getenv("AWS_S3_BUCKET")
input_path = f"s3a://{bucket_name}/silver/btc_prices"
output_path = f"s3a://{bucket_name}/gold/btc_metrics_1min"
checkpoint_path = os.getenv("GOLD_CHECKPOINT_PATH", f"s3a://{bucket_name}/checkpoints/gold_btc_metrics_1min")
run_mode = os.getenv("GOLD_RUN_MODE", "batch").strip().lower()
watermark_delay = os.getenv("GOLD_WATERMARK_DELAY", "10 minutes")

silver_schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("price", DecimalType(18, 2), True),
    StructField("quantity", DoubleType(), True),
    StructField("trade_id", LongType(), True),
    StructField("event_date", DateType(), True),
    StructField("ingested_at", TimestampType(), True),
])


def build_gold_agg(df_silver):
    return df_silver.groupBy(
        window(col("event_time"), "1 minute"),
        col("symbol")
    ).agg(
        avg("price").cast(DecimalType(18, 2)).alias("avg_price"),
        sum("quantity").cast(DecimalType(18, 8)).alias("total_quantity"),
        count("trade_id").alias("trade_count")
    ).select(
        col("window.start").alias("time_start"),
        col("symbol"),
        col("avg_price"),
        col("total_quantity"),
        col("trade_count")
    ).withColumn(
        "event_date", to_date(col("time_start"))
    ).withColumn(
        "year", year(col("time_start"))
    ).withColumn(
        "month", month(col("time_start"))
    ).withColumn(
        "day", dayofmonth(col("time_start"))
    )


if run_mode == "stream":
    # Streaming mode: use watermark to handle late data and bound state size.
    df_silver_stream = spark.readStream.schema(silver_schema).parquet(input_path).withWatermark("event_time", watermark_delay)
    df_gold_stream = build_gold_agg(df_silver_stream)

    query = df_gold_stream.writeStream \
        .format("parquet") \
        .outputMode("append") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint_path) \
        .partitionBy("symbol", "year", "month", "day") \
        .trigger(processingTime="1 minute") \
        .start()

    print(f"Streaming query started. checkpointLocation={checkpoint_path}")
    query.awaitTermination()
else:
# Batch mode
    df_silver = spark.read.schema(silver_schema).parquet(input_path)
    df_gold = build_gold_agg(df_silver).orderBy("time_start")

    # --- เริ่มส่วน GREAT EXPECTATIONS ---
    print("🔍 Running Data Quality Checks with Great Expectations...")
    
    # 1. แปลง Spark DF เป็น GX Dataset
    gx_context = SparkDFDataset(df_gold)

    # 2. ตั้งกฎ (Expectations)
    results = []
    
    # กฎ 1: ราคาเฉลี่ยต้องห้ามเป็น Null และต้องมากกว่า 0
    results.append(gx_context.expect_column_values_to_not_be_null("avg_price"))
    results.append(gx_context.expect_column_values_to_be_between("avg_price", min_value=0.01))

    # กฎ 2: จำนวน Trade ต้องเป็นบวกเสมอ
    results.append(gx_context.expect_column_values_to_be_between("trade_count", min_value=0))

    # กฎ 3: เช็คว่า symbol ต้องไม่มีค่าประหลาดหลุดมา (ต้องเป็น BTCUSDT เท่านั้นในที่นี้)
    results.append(gx_context.expect_column_values_to_be_in_set("symbol", ["BTCUSDT"]))

    # 3. ตรวจสอบผลลัพธ์ทั้งหมด
    success_flags = [res.success for res in results]
    
    if all(success_flags):
        print("✅ Data Quality Passed! Writing to S3 Gold Layer...")
        df_gold.show(truncate=False)
        df_gold.write.mode("append").partitionBy("symbol", "year", "month", "day").parquet(output_path)
        print(f"Gold Data saved to: {output_path}")
    else:
        print("❌ DATA QUALITY FAILED! Review the expectations before proceeding.")
        # วนลูปโชว์ว่าอันไหนพัง
        for i, res in enumerate(results):
            if not res.success:
                print(f"FAILED RULE {i}: {res.exception_info if 'exception_info' in res else 'Validation failed'}")
        
        # มึงสามารถเลือกได้ว่าจะหยุดโปรแกรม (raise Exception) หรือจะแค่ Log ไว้
        # raise Exception("Data Quality Error: Pipeline Halted.")

    # --- จบส่วน GREAT EXPECTATIONS ---

spark.stop()
