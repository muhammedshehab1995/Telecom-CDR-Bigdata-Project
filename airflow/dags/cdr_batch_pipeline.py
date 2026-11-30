"""
CDR Batch Pipeline (Airflow DAG)
================================
Runs the daily batch layer of the Lambda architecture:

    spark_ingest_and_clean  ->  spark_feature_engineering  ->  upload_analytics_to_s3

The Spark jobs live in batch/jupyter/notebooks/jobs/ and are mounted into the
Spark containers at /opt/spark-apps/jobs/. Airflow does not ship Spark itself,
so each Spark task runs "spark-submit" inside the "spark-master" container
through the Docker socket (mounted in docker-compose-batch.yml).

The S3 upload step is skipped automatically when no AWS credentials are set,
so the pipeline also runs fully offline.
"""

import os
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator

SPARK_CONTAINER = os.getenv("SPARK_MASTER_CONTAINER", "spark-master")
JOBS_DIR = "/opt/spark-apps/jobs"

SPARK_SUBMIT = [
    "spark-submit",
    "--master", "spark://spark-master:7077",
    "--executor-memory", "2g",
    "--driver-memory", "1g",
    "--conf", "spark.sql.catalogImplementation=hive",
    "--conf", "spark.hadoop.fs.defaultFS=hdfs://namenode:9000",
    "--conf", "spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083",
    "--conf", "spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse",
]


def run_spark_job(script: str, **_):
    """Run spark-submit inside the spark-master container and stream its logs."""
    import docker  # installed through _PIP_ADDITIONAL_REQUIREMENTS

    client = docker.from_env()
    command = SPARK_SUBMIT + [f"{JOBS_DIR}/{script}"]
    print("Running in", SPARK_CONTAINER, ":", " ".join(command))

    exec_id = client.api.exec_create(
        SPARK_CONTAINER,
        command,
        environment={
            "HADOOP_USER_NAME": "root",
            "CDR_HASH_SALT": os.getenv("CDR_HASH_SALT", "random_salt_2025"),
        },
    )["Id"]
    for chunk in client.api.exec_start(exec_id, stream=True):
        print(chunk.decode(errors="replace"), end="")

    exit_code = client.api.exec_inspect(exec_id)["ExitCode"]
    if exit_code != 0:
        raise RuntimeError(f"{script} failed with exit code {exit_code}")
    print(f"{script} finished successfully")


def upload_analytics_to_s3(**_):
    """Upload the exported analytics Parquet files to the S3 data lake."""
    if not os.getenv("AWS_ACCESS_KEY_ID"):
        raise AirflowSkipException("AWS credentials not set - skipping S3 upload (local run).")

    subprocess.run(
        [
            "python3", "/opt/airflow/scripts/upload_to_s3.py",
            "--source", "/mnt/data/analytics",
            "--bucket", os.getenv("CDR_S3_BUCKET", "cdr-telecom-data-lake-dev"),
            "--region", os.getenv("AWS_DEFAULT_REGION", "me-south-1"),
        ],
        check=True,
    )


default_args = {
    "owner": "muhammedshehab1995",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="cdr_batch_pipeline",
    description="Daily CDR batch pipeline: ingest & clean -> hourly features -> S3",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["cdr", "spark", "hive", "batch"],
) as dag:

    spark_ingestion = PythonOperator(
        task_id="spark_ingest_and_clean",
        python_callable=run_spark_job,
        op_kwargs={"script": "cdr_ingest_and_clean.py"},
    )

    spark_features = PythonOperator(
        task_id="spark_feature_engineering",
        python_callable=run_spark_job,
        op_kwargs={"script": "cdr_feature_engineering.py"},
    )

    upload_s3 = PythonOperator(
        task_id="upload_analytics_to_s3",
        python_callable=upload_analytics_to_s3,
    )

    spark_ingestion >> spark_features >> upload_s3
