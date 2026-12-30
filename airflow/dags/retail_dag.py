from datetime import datetime
from io import BytesIO
import zipfile

import requests

from airflow.sdk import dag, task
from airflow.models.param import Param
from airflow.providers.standard.operators.empty import EmptyOperator

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import (
    SparkKubernetesSensor,
)


default_args = {
    "owner": "zablon",
    "start_date": datetime(2026, 12, 12),
    "retries": 1,
}


@dag(
    dag_id="retail_processing",
    default_args=default_args,
    schedule="@once",
    catchup=False,
    description="Retail data ingestion, Spark ETL and AWS Glue catalog update",
    tags=["retail", "spark", "s3", "glue"],
    params={
        "s3_bucket": Param(
            "demo1",
            type="string",
            description="S3 bucket for retail data",
        ),
    },
)
def retail_processing():

    start = EmptyOperator(task_id="start")

    @task(task_id="ingest_retail_data")
    def data_acquisition(s3_bucket: str) -> str:

        repo = "zablon-oigo/aws-batch-pipeline-spark-trino"
        tag = "dataset-v1"

        url = (
            f"https://github.com/{repo}/releases/"
            f"download/{tag}/retail.zip"
        )

        print("Downloading retail dataset...")

        response = requests.get(
            url,
            timeout=120,
            allow_redirects=True,
        )
        response.raise_for_status()

        if not response.content.startswith(b"PK"):
            raise ValueError("Downloaded file is not a valid ZIP archive")

        print("Extracting retail.csv...")

        with zipfile.ZipFile(BytesIO(response.content)) as archive:

            if "retail.csv" not in archive.namelist():
                raise FileNotFoundError(
                    "retail.csv not found inside the ZIP archive"
                )

            csv_data = archive.read("retail.csv")

        print(f"Original CSV size: {len(csv_data):,} bytes")

        s3_key = "landing/retail/retail.csv"

        s3 = S3Hook(aws_conn_id="aws_conn")

        s3.load_bytes(
            bytes_data=csv_data,
            key=s3_key,
            bucket_name=s3_bucket,
            replace=True,
        )

        input_path = f"s3a://{s3_bucket}/{s3_key}"

        print(f"Original retail dataset uploaded to: {input_path}")

        return input_path


    spark_retail_etl = SparkKubernetesOperator(
        task_id="spark_retail_etl",
        namespace="spark-apps",
        application_file="/opt/airflow/spark/spark-job.yaml",
        kubernetes_conn_id="kubernetes_default",
        do_xcom_push=True,
    )


    spark_retail_etl_sensor = SparkKubernetesSensor(
        task_id="spark_retail_etl_sensor",
        namespace="spark-apps",
        application_name=(
            "{{ task_instance.xcom_pull("
            "task_ids='spark_retail_etl'"
            ")['metadata']['name'] }}"
        ),
        kubernetes_conn_id="kubernetes_default",
    )

    glue_crawler = GlueCrawlerOperator(
        task_id="glue_crawler_retail",
        config={
            "Name": "retail_crawler",
        },
        aws_conn_id="aws_conn",
        region_name="us-east-1",
        wait_for_completion=True,
    )

    end = EmptyOperator(task_id="end")


    retail_input = data_acquisition(
        s3_bucket="{{ params.s3_bucket }}"
    )

    start >> retail_input
    retail_input >> spark_retail_etl
    spark_retail_etl >> spark_retail_etl_sensor
    spark_retail_etl_sensor >> glue_crawler
    glue_crawler >> end


retail_processing()