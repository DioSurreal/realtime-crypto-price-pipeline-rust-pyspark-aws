import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, to_timestamp, to_date, current_timestamp, round
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType, DecimalType
from dotenv import load_dotenv

# 1. โหลดค่าจาก .env และเช็กค่าจำเป็น
load_dotenv()
required_env = ["AWS_S3_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"]
missing_env = [key for key in required_env if not os.getenv(key)]
if missing_env:
    raise ValueError(f"Missing required env vars: {', '.join(missing_env)}")

print(f"Bucket Name: {os.getenv('AWS_S3_BUCKET')}")
print(f"Access Key Start: {os.getenv('AWS_ACCESS_KEY_ID')[:5]}...")

# 2. ตั้งค่า Spark ให้รู้จัก S3
spark = SparkSession.builder \
    .appName("CryptoPriceBronzeToSilver") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.sql.caseSensitive", "true") \
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY")) \
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{os.getenv('AWS_REGION')}.amazonaws.com") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()

# 3. กำหนด Schema ให้ตรงกับ JSON จาก Bronze
# {"e":"trade","E":1772725983065,"s":"BTCUSDT","t":6068126284,"p":"71622.17000000","q":"0.00007000","T":1772725983065,"m":true,"M":true}
schema = StructType([
    StructField("e", StringType(), True),
    StructField("E", LongType(), True),
    StructField("s", StringType(), True),
    StructField("t", LongType(), True),
    StructField("p", StringType(), True), # ราคาเป็น String มาก่อน
    StructField("q", StringType(), True),
    StructField("T", LongType(), True),
    StructField("m", BooleanType(), True),
    StructField("M", BooleanType(), True)
])

# 4. อ่านข้อมูลจาก S3 (Bronze Layer)
bucket_name = os.getenv("AWS_S3_BUCKET")
input_path = f"s3a://{bucket_name}/bronze/*.json"

print(f"Reading data from: {input_path}")
df_raw = spark.read.json(input_path, schema=schema)

# 5. Transform + Data Quality เบื้องต้นให้เป็น Silver Layer
df_silver = df_raw.select(
    col("s").alias("symbol"),
    to_timestamp(from_unixtime(col("E") / 1000)).alias("event_time"),
    round(col("p").cast(DoubleType()), 2).cast(DecimalType(18, 2)).alias("price"),
    col("q").cast(DoubleType()).alias("quantity"),
    col("t").alias("trade_id")
).filter(
    col("symbol").isNotNull() &
    col("event_time").isNotNull() &
    col("price").isNotNull() &
    col("quantity").isNotNull() &
    col("trade_id").isNotNull()
).dropDuplicates(["trade_id"]).withColumn(
    "event_date", to_date(col("event_time"))
).withColumn(
    "ingested_at", current_timestamp()
)

# 6. โชว์ผลลัพธ์ (Debug)
df_silver.show(10)

# 7. เซฟเป็น Parquet (Silver Layer)
output_path = f"s3a://{bucket_name}/silver/btc_prices"
df_silver.write.mode("append").partitionBy("event_date").parquet(output_path)

print(f"✅ Silver Data saved to: {output_path}")
