from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

SPARK_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
PYSPARK_HOME = "/home/airflow/.local/lib/python3.12/site-packages/pyspark"
REQUIRED_ENV_VARS = [
    "AWS_S3_BUCKET",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_REGION",
]


def validate_runtime_env() -> None:
    missing = [key for key in REQUIRED_ENV_VARS if not os.getenv(key)]
    if missing:
        raise AirflowFailException(
            "Missing required environment variables for Spark jobs: " + ", ".join(missing)
        )


def build_spark_env() -> dict[str, str]:
    env = {key: os.getenv(key, "") for key in REQUIRED_ENV_VARS}
    # Airflow image has pyspark installed via pip, not /opt/bitnami/spark.
    env["SPARK_HOME"] = PYSPARK_HOME
    env["GOLD_RUN_MODE"] = os.getenv("GOLD_RUN_MODE", "stream")
    env["GOLD_WATERMARK_DELAY"] = os.getenv("GOLD_WATERMARK_DELAY", "10 minutes")
    env["KAFKA_BOOTSTRAP_SERVERS"] = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    env["KAFKA_SILVER_TOPIC"] = os.getenv("KAFKA_SILVER_TOPIC", "crypto-silver")
    return env


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="bronze_to_gold_pipeline",
    start_date=datetime(2026, 3, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["spark", "lakehouse", "bronze-silver-gold"],
) as dag:
    precheck_env = PythonOperator(
        task_id="precheck_runtime_env",
        python_callable=validate_runtime_env,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        conn_id="spark_main",
        application="/opt/airflow/pyspark-job/bronze_to_silver.py",
        packages=SPARK_PACKAGES,
        env_vars=build_spark_env(),
        verbose=True,
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        conn_id="spark_main",
        application="/opt/airflow/pyspark-job/silver_to_gold.py",
        packages=SPARK_PACKAGES,
        env_vars=build_spark_env(),
        verbose=True,
    )

    precheck_env >> bronze_to_silver >> silver_to_gold
