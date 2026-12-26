"""
pipeline_lib.py
----------------
Shared, framework-agnostic pipeline logic for the
CSV -> validate -> transform -> Parquet -> MinIO pipeline.

Kept separate from the Airflow DAG file so it can be:
  1. imported by the Airflow DAG (dags/ingestion/amazon_ecommerce_orders_to_minio.py)
  2. imported directly by unit tests (tests/test_pipeline_standalone.py)
    without needing a running Airflow instance.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

logger = logging.getLogger(__name__)

# Map schema_expected.yaml's logical dtypes to pandas dtype checks.
# pandas >= 2.x may report "object" or "string"; pandas 3.x's default
# string-inference backend reports "str" for the same underlying data,
# so all three are accepted as equivalent.
_DTYPE_GROUPS: dict[str, tuple[str, ...]] = {
    "string": ("object", "string", "str"),
    "int": ("int64", "int32", "Int64"),
    "float": ("float64", "float32"),
    "date": ("object", "string", "str"),       # loaded as string, parsed later
    "datetime": ("object", "string", "str"),   # loaded as string, parsed later
}


class SchemaValidationError(Exception):
    """Raised when the incoming CSV does not satisfy schema_expected.yaml."""


class FileCheckError(Exception):
    """Raised when the source CSV is missing or empty."""


# ---------------------------------------------------------------------------
# Task (a): File check
# ---------------------------------------------------------------------------
def check_file_exists(csv_path: str | Path) -> str:
    """Ensure the source CSV exists and is non-empty. Returns the path (str)."""
    path = Path(csv_path)
    if not path.exists():
        raise FileCheckError(f"Source CSV not found at: {path}")
    if path.stat().st_size == 0:
        raise FileCheckError(f"Source CSV at {path} is empty (0 bytes)")
    logger.info("File check passed: %s (%.2f MB)", path, path.stat().st_size / 1e6)
    return str(path)


# ---------------------------------------------------------------------------
# Task (b): Schema validation
# ---------------------------------------------------------------------------
def load_schema_contract(schema_yaml_path: str | Path) -> dict[str, Any]:
    with open(schema_yaml_path, "r") as f:
        contract = yaml.safe_load(f)
    if "columns" not in contract:
        raise SchemaValidationError(
            f"Malformed schema contract at {schema_yaml_path}: missing 'columns' key"
        )
    return contract


def validate_schema(csv_path: str | Path, schema_yaml_path: str | Path) -> pd.DataFrame:
    """
    Validate the CSV's columns/dtypes against schema_expected.yaml.
    Raises SchemaValidationError on any mismatch. Returns the loaded DataFrame
    on success so downstream tasks don't have to re-read the CSV.
    """
    contract = load_schema_contract(schema_yaml_path)
    expected_cols = [c["name"] for c in contract["columns"]]

    df = pd.read_csv(csv_path)

    actual_cols = list(df.columns)
    missing = set(expected_cols) - set(actual_cols)
    extra = set(actual_cols) - set(expected_cols)
    if missing:
        raise SchemaValidationError(f"CSV is missing expected columns: {sorted(missing)}")
    if extra:
        raise SchemaValidationError(f"CSV has unexpected extra columns: {sorted(extra)}")

    # Re-order to contract order for determinism downstream.
    df = df[expected_cols]

    for col_spec in contract["columns"]:
        name = col_spec["name"]
        expected_dtype = col_spec["dtype"]
        nullable = col_spec.get("nullable", True)

        allowed_pandas_dtypes = _DTYPE_GROUPS.get(expected_dtype)
        if allowed_pandas_dtypes is None:
            raise SchemaValidationError(f"Unknown dtype '{expected_dtype}' for column '{name}'")

        actual_dtype = str(df[name].dtype)
        if actual_dtype not in allowed_pandas_dtypes:
            raise SchemaValidationError(
                f"Column '{name}' has dtype '{actual_dtype}', "
                f"expected one of {allowed_pandas_dtypes} (contract: {expected_dtype})"
            )

        if not nullable and df[name].isnull().any():
            null_count = int(df[name].isnull().sum())
            raise SchemaValidationError(
                f"Column '{name}' is declared non-nullable but has {null_count} null value(s)"
            )

    logger.info(
        "Schema validation passed: %d columns, %d rows against contract '%s'",
        len(expected_cols), len(df), contract.get("dataset_name", "?"),
    )
    return df


# ---------------------------------------------------------------------------
# Task (c): Transform
# ---------------------------------------------------------------------------
def transform(df: pd.DataFrame, contract: dict[str, Any]) -> pd.DataFrame:
    """
    Normalize the validated DataFrame:
      - strip whitespace on string columns
      - parse date / datetime columns
      - cast numeric columns to their contract dtype
      - leave nullable columns (e.g. rating) as-is
    """
    df = df.copy()

    for col_spec in contract["columns"]:
        name = col_spec["name"]
        dtype = col_spec["dtype"]

        if dtype == "string":
            df[name] = df[name].astype("string").str.strip()
        elif dtype == "date":
            df[name] = pd.to_datetime(df[name], errors="raise").dt.date
        elif dtype == "datetime":
            df[name] = pd.to_datetime(df[name], errors="raise")
        elif dtype == "int":
            df[name] = pd.to_numeric(df[name], errors="raise").astype("int64")
        elif dtype == "float":
            df[name] = pd.to_numeric(df[name], errors="raise").astype("float64")

    # Drop exact duplicate rows on the primary key, keep first occurrence.
    pk = contract.get("primary_key")
    if pk and df[pk].duplicated().any():
        dup_count = int(df[pk].duplicated().sum())
        logger.warning("Dropping %d duplicate rows on primary key '%s'", dup_count, pk)
        df = df.drop_duplicates(subset=[pk], keep="first")

    logger.info("Transform complete: %d rows, %d columns", len(df), len(df.columns))
    return df


# ---------------------------------------------------------------------------
# Task (d): Parquet conversion (partitioned)
# ---------------------------------------------------------------------------
def write_partitioned_parquet(
    df: pd.DataFrame,
    output_dir: str | Path,
    partition_cols: list[str],
) -> str:
    """
    Write df as Hive-partitioned Parquet under output_dir, partitioned by
    partition_cols (e.g. ['order_year', 'order_month']).
    Returns the output_dir as a string.
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # pyarrow needs a real engine installed; pandas dispatches to it.
    df.to_parquet(
        output_dir,
        engine="pyarrow",
        partition_cols=partition_cols,
        compression="snappy",
        index=False,
    )
    n_files = sum(1 for _ in output_dir.rglob("*.parquet"))
    logger.info("Wrote %d partitioned Parquet file(s) under %s", n_files, output_dir)
    return str(output_dir)


# ---------------------------------------------------------------------------
# Task (e): Upload to MinIO
# ---------------------------------------------------------------------------
def upload_directory_to_minio(
    local_dir: str | Path,
    bucket: str,
    key_prefix: str,
    endpoint_url: str | None,
    access_key: str,
    secret_key: str,
    secure: bool = False,
) -> int:
    """
    Recursively upload every file under local_dir to
    s3://{bucket}/{key_prefix}/<relative path>, preserving the
    Hive partition folder structure. Returns the number of files uploaded.

    endpoint_url: the MinIO server URL (e.g. "minio:9000"). Pass None only
    in tests that mock the standard AWS S3 endpoint (e.g. via moto) instead
    of a real MinIO server.
    """
    import boto3
    from botocore.client import Config

    client_kwargs: dict[str, Any] = dict(
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    if endpoint_url:
        scheme = "https" if secure else "http"
        if not endpoint_url.startswith("http"):
            endpoint_url = f"{scheme}://{endpoint_url}"
        client_kwargs["endpoint_url"] = endpoint_url

    s3 = boto3.client("s3", **client_kwargs)

    # Ensure bucket exists (idempotent).
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)
        logger.info("Created MinIO bucket '%s'", bucket)

    local_dir = Path(local_dir)
    uploaded = 0
    for file_path in local_dir.rglob("*.parquet"):
        rel_path = file_path.relative_to(local_dir).as_posix()
        key = f"{key_prefix.rstrip('/')}/{rel_path}"
        s3.upload_file(str(file_path), bucket, key)
        uploaded += 1
        logger.debug("Uploaded %s -> s3://%s/%s", file_path, bucket, key)

    logger.info("Uploaded %d Parquet file(s) to s3://%s/%s", uploaded, bucket, key_prefix)
    return uploaded


# ---------------------------------------------------------------------------
# End-to-end convenience runner (used by both the DAG and standalone tests)
# ---------------------------------------------------------------------------
def run_pipeline(
    csv_path: str,
    schema_yaml_path: str,
    staging_dir: str,
    minio_endpoint: str,
    minio_access_key: str,
    minio_secret_key: str,
    minio_bucket: str,
    minio_secure: bool = False,
    do_upload: bool = True,
) -> dict[str, Any]:
    checked_path = check_file_exists(csv_path)
    df = validate_schema(checked_path, schema_yaml_path)
    contract = load_schema_contract(schema_yaml_path)
    clean_df = transform(df, contract)
    out_dir = write_partitioned_parquet(clean_df, staging_dir, contract["partition_by"])

    uploaded = 0
    if do_upload:
        uploaded = upload_directory_to_minio(
            local_dir=out_dir,
            bucket=minio_bucket,
            key_prefix=contract["target"]["path_prefix"],
            endpoint_url=minio_endpoint,
            access_key=minio_access_key,
            secret_key=minio_secret_key,
            secure=minio_secure,
        )

    return {
        "rows_processed": len(clean_df),
        "parquet_dir": out_dir,
        "files_uploaded": uploaded,
    }
