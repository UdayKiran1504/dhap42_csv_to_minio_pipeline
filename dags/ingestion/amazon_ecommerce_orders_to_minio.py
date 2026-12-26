"""
amazon_ecommerce_orders_to_minio.py

DAG: CSV -> Parquet -> MinIO ingestion pipeline for the
`amazon_ecommerce_orders` dataset (DHAP-45 / Story 3).

Tasks:
  a. file_check          - ensure sample.csv exists
  b. schema_validation   - validate CSV columns/types vs schema_expected.yaml
  c. transform            - normalize (strip whitespace, nulls, type casting)
  d. parquet_conversion  - write as partitioned Parquet
  e. upload_to_minio     - push Parquet to the bucket/path from MANIFEST.md

The DAG fails on schema mismatch or load error (tasks raise on failure,
which Airflow surfaces as a failed task instance / failed DAG run).
"""

from __future__ import annotations

import os
import shutil
import sys
from datetime import datetime

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

# pipeline_lib.py lives alongside this file in dags/ingestion/. Explicitly
# add this file's directory to sys.path rather than relying on Airflow's
# DAG-folder auto-discovery, so the import works the same way whether the
# DAG is parsed by the scheduler, DagBag(), or `airflow dags test`.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pipeline_lib as lib

CSV_SOURCE_PATH = os.environ.get("CSV_SOURCE_PATH", "/opt/airflow/dags/extraction/sample.csv")
SCHEMA_CONTRACT_PATH = os.environ.get("SCHEMA_CONTRACT_PATH", "/opt/airflow/config/schema_expected.yaml")
STAGING_DIR = os.environ.get(
    "LOCAL_PARQUET_STAGING_DIR", "/opt/airflow/data/staging/amazon_ecommerce_orders"
)

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "dhap-lakehouse")
MINIO_SECURE = os.environ.get("MINIO_SECURE", "false").lower() == "true"

default_args = {
    "owner": "dataeng",
    "retries": 1,
}


@dag(
    dag_id="amazon_ecommerce_orders_to_minio",
    description="CSV -> validate -> transform -> partitioned Parquet -> MinIO",
    schedule=None,  # trigger manually / from the UI; set a cron string to run on a schedule
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["dhap", "ingestion", "minio", "parquet"],
)
def amazon_ecommerce_orders_to_minio():

    @task
    def file_check() -> str:
        """(a) File check — ensure sample.csv exists."""
        try:
            return lib.check_file_exists(CSV_SOURCE_PATH)
        except lib.FileCheckError as e:
            raise AirflowFailException(str(e)) from e

    @task
    def schema_validation(csv_path: str) -> str:
        """(b) Schema validation — check CSV columns/types vs schema_expected.yaml.

        Returns the checked csv_path through (validation re-reads the CSV
        internally); kept as a pass-through so downstream tasks only need
        one XCom key for the source path.
        """
        try:
            lib.validate_schema(csv_path, SCHEMA_CONTRACT_PATH)
        except lib.SchemaValidationError as e:
            raise AirflowFailException(f"Schema validation failed: {e}") from e
        return csv_path

    @task
    def transform_task(csv_path: str) -> str:
        """(c) Transform — normalize (strip whitespace, nulls, type casting).

        Re-validates (cheap) then transforms and stages the cleaned data as
        an intermediate CSV so the parquet task can run independently.
        """
        contract = lib.load_schema_contract(SCHEMA_CONTRACT_PATH)
        df = lib.validate_schema(csv_path, SCHEMA_CONTRACT_PATH)
        clean_df = lib.transform(df, contract)

        intermediate_path = os.path.join(os.path.dirname(STAGING_DIR), "_clean_amazon_ecommerce_orders.parquet")
        os.makedirs(os.path.dirname(intermediate_path), exist_ok=True)
        clean_df.to_parquet(intermediate_path, engine="pyarrow", index=False)
        return intermediate_path

    @task
    def parquet_conversion(intermediate_path: str) -> str:
        """(d) Parquet conversion — write as partitioned Parquet."""
        import pandas as pd

        contract = lib.load_schema_contract(SCHEMA_CONTRACT_PATH)
        clean_df = pd.read_parquet(intermediate_path)

        if os.path.isdir(STAGING_DIR):
            shutil.rmtree(STAGING_DIR)  # idempotent re-runs

        out_dir = lib.write_partitioned_parquet(clean_df, STAGING_DIR, contract["partition_by"])
        return out_dir

    @task
    def upload_to_minio(parquet_dir: str) -> int:
        """(e) Upload to MinIO — put Parquet into bucket/path from MANIFEST.md."""
        contract = lib.load_schema_contract(SCHEMA_CONTRACT_PATH)
        try:
            uploaded = lib.upload_directory_to_minio(
                local_dir=parquet_dir,
                bucket=MINIO_BUCKET,
                key_prefix=contract["target"]["path_prefix"],
                endpoint_url=MINIO_ENDPOINT,
                access_key=MINIO_ACCESS_KEY,
                secret_key=MINIO_SECRET_KEY,
                secure=MINIO_SECURE,
            )
        except Exception as e:  # noqa: BLE001 - surface any load error as a DAG failure
            raise AirflowFailException(f"MinIO upload failed: {e}") from e

        if uploaded == 0:
            raise AirflowFailException("MinIO upload completed but 0 files were uploaded")
        return uploaded

    csv_path = file_check()
    validated_path = schema_validation(csv_path)
    clean_path = transform_task(validated_path)
    parquet_dir = parquet_conversion(clean_path)
    upload_to_minio(parquet_dir)


amazon_ecommerce_orders_to_minio()
