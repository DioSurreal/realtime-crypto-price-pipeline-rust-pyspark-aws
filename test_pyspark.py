from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="spark_test_pipeline",
    start_date=datetime(2026, 3, 1),
    schedule=None,
    catchup=False,
) as dag:
    submit_job = SparkSubmitOperator(
        task_id="run_pyspark_script",
        conn_id="spark_default",
        application="/opt/airflow/pyspark-job/bronze_to_silver.py",
        packages="org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
        verbose=True,
    )

    submit_job
