from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator


PROJECT_DIR = os.getenv("ETL_PROJECT_DIR", "/opt/airflow/project")
RAW_PREFIX = os.getenv("S3_RAW_PREFIX", "raw")
PROCESSED_PREFIX = os.getenv("S3_PROCESSED_PREFIX", "processed")
S3_BUCKET = os.getenv("S3_BUCKET", "data-lake")
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "")
REDSHIFT_IAM_ROLE = os.getenv("REDSHIFT_IAM_ROLE", "")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="end_to_end_etl_pipeline",
    description="Extract API data, transform with Spark, and load to Redshift",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["data-engineering", "batch", "s3", "spark", "redshift"],
) as dag:
    extract = BashOperator(
        task_id="extract_api_to_s3",
        bash_command=(
            f"python {PROJECT_DIR}/src/api_extract.py "
            f"--bucket {S3_BUCKET} --prefix {RAW_PREFIX} "
            f"{('--endpoint-url ' + S3_ENDPOINT_URL) if S3_ENDPOINT_URL else ''}"
        ),
    )

    transform = BashOperator(
        task_id="transform_with_spark",
        bash_command=(
            f"spark-submit --master local[*] {PROJECT_DIR}/src/transform_spark.py "
            f"--input s3a://{S3_BUCKET}/{RAW_PREFIX}/ "
            f"--output s3a://{S3_BUCKET}/{PROCESSED_PREFIX}/"
        ),
    )

    load = BashOperator(
        task_id="load_to_redshift",
        bash_command=(
            f"python {PROJECT_DIR}/src/redshift_load.py "
            f"--s3-uri s3://{S3_BUCKET}/{PROCESSED_PREFIX}/ "
            f"--iam-role {REDSHIFT_IAM_ROLE}"
        ),
    )

    extract >> transform >> load
