import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from pyathena import connect
import os
from dotenv import load_dotenv

AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
REGION_NAME = os.getenv("AWS_REGION")
S3_STAGING_DIR = "s3://my-crypto-lakehouse-0e4fa651/athena-results/"

conn = connect(
    aws_access_key_id=AWS_ACCESS_KEY,
    aws_secret_access_key=AWS_SECRET_KEY,
    region_name=REGION_NAME,
    s3_staging_dir=S3_STAGING_DIR
)

query = """
SELECT 
    time_start,
    symbol,
    avg_price,
    total_quantity,
    trade_count
FROM 
    crypto_lakehouse.btc_gold_features
ORDER BY 
    time_start ASC;
"""

df = pd.read_sql(query, conn)

print(df.head())
print(df.info())