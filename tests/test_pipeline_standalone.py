"""
Standalone end-to-end test of pipeline_lib.py against the real
amazon_ecommerce_orders dataset — runs without Airflow or a live MinIO
server (MinIO is mocked with moto's mock_aws).

Run with:  python tests/test_pipeline_standalone.py
"""
import glob
import os
import shutil
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags", "ingestion"))
import pipeline_lib as lib  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), "..")
CSV_PATH = os.path.join(ROOT, "dags", "extraction", "sample.csv")
SCHEMA_PATH = os.path.join(ROOT, "config", "schema_expected.yaml")
STAGING_DIR = os.path.join(ROOT, "data", "staging", "amazon_ecommerce_orders")


def test_file_check():
    path = lib.check_file_exists(CSV_PATH)
    assert path == CSV_PATH
    print("[PASS] file_check")


def test_file_check_missing_raises():
    try:
        lib.check_file_exists("/tmp/does_not_exist.csv")
        raise AssertionError("expected FileCheckError")
    except lib.FileCheckError:
        print("[PASS] file_check raises on missing file")


def test_schema_validation():
    df = lib.validate_schema(CSV_PATH, SCHEMA_PATH)
    assert len(df) == 100_000
    assert len(df.columns) == 35
    print(f"[PASS] schema_validation: {len(df)} rows, {len(df.columns)} cols")
    return df


def test_schema_validation_catches_mismatch(tmp_bad_csv):
    try:
        lib.validate_schema(tmp_bad_csv, SCHEMA_PATH)
        raise AssertionError("expected SchemaValidationError")
    except lib.SchemaValidationError as e:
        print(f"[PASS] schema_validation rejects bad CSV ({e})")


def test_transform(df):
    contract = lib.load_schema_contract(SCHEMA_PATH)
    clean = lib.transform(df, contract)
    assert clean["order_id"].duplicated().sum() == 0
    assert str(clean["order_date"].dtype) in ("object",)
    assert clean["order_id"].str.startswith("AMZ").all()
    print(f"[PASS] transform: {len(clean)} rows after cleaning")
    return clean


def test_parquet_write(clean_df):
    if os.path.isdir(STAGING_DIR):
        shutil.rmtree(STAGING_DIR)
    contract = lib.load_schema_contract(SCHEMA_PATH)
    out_dir = lib.write_partitioned_parquet(clean_df, STAGING_DIR, contract["partition_by"])
    files = glob.glob(os.path.join(out_dir, "**", "*.parquet"), recursive=True)
    assert len(files) > 0
    # sanity: partition folders look like order_year=2025/order_month=6
    assert any("order_year=" in f and "order_month=" in f for f in files)
    print(f"[PASS] parquet_conversion: {len(files)} partitioned files written")
    return out_dir


def test_upload_to_minio_mocked(parquet_dir):
    from moto import mock_aws

    with mock_aws():
        uploaded = lib.upload_directory_to_minio(
            local_dir=parquet_dir,
            bucket="dhap-lakehouse",
            key_prefix="amazon_ecommerce_orders",
            endpoint_url=None,  # moto mocks the standard AWS S3 endpoint, not custom hosts
            access_key="testkey",
            secret_key="testsecret",
        )
        assert uploaded > 0
        print(f"[PASS] upload_to_minio: {uploaded} files uploaded (mocked)")

        # Verify round-trip: read one uploaded object back.
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
        objs = s3.list_objects_v2(Bucket="dhap-lakehouse", Prefix="amazon_ecommerce_orders")
        assert objs["KeyCount"] == uploaded
        print(f"[PASS] verified {objs['KeyCount']} objects present in mocked MinIO bucket")


def test_readback_parquet_matches_csv(parquet_dir):
    import pandas as pd
    reloaded = pd.read_parquet(parquet_dir)
    assert len(reloaded) == 100_000
    assert round(reloaded["order_total"].sum(), 2) > 0
    print(f"[PASS] readback: {len(reloaded)} rows, sum(order_total)={reloaded['order_total'].sum():,.2f}")


if __name__ == "__main__":
    import pandas as pd

    test_file_check()
    test_file_check_missing_raises()

    # build a deliberately broken CSV (missing a required column) to prove
    # the DAG's schema-mismatch failure path works
    bad_csv_path = "/tmp/bad_sample.csv"
    full = pd.read_csv(CSV_PATH, nrows=5)
    full.drop(columns=["order_total"]).to_csv(bad_csv_path, index=False)
    test_schema_validation_catches_mismatch(bad_csv_path)

    df = test_schema_validation()
    clean_df = test_transform(df)
    parquet_dir = test_parquet_write(clean_df)
    test_readback_parquet_matches_csv(parquet_dir)
    test_upload_to_minio_mocked(parquet_dir)

    print("\nALL TESTS PASSED ✅")
