# MANIFEST — amazon_ecommerce_orders

## Dataset name
`amazon_ecommerce_orders`

## Source
- **Local CSV path (mounted into Airflow container):** `dags/extraction/sample.csv`
- **Rows:** 100,000
- **Columns:** 35
- **Format:** comma-separated, header row present, UTF-8

## Schema contract
Defined in [`config/schema_expected.yaml`](../../config/schema_expected.yaml).
Primary key: `order_id`.

## Target (MinIO)
| Field | Value |
|---|---|
| Bucket | `dhap-lakehouse` |
| Path prefix | `amazon_ecommerce_orders` |
| Format | Apache Parquet (Snappy compression) |
| Partitioning | `order_year=<yyyy>/order_month=<m>` (Hive-style) |
| Final layout | `s3://dhap-lakehouse/amazon_ecommerce_orders/order_year=2025/order_month=1/part-*.parquet` |

## Pipeline stages (Story 3)
1. **File check** — confirm `dags/extraction/sample.csv` exists and is non-empty.
2. **Schema validation** — compare CSV columns/dtypes against `schema_expected.yaml`; fail DAG on mismatch.
3. **Transform** — trim whitespace on string columns, coerce dtypes, normalize nulls (`rating` is legitimately null for non-applicable orders and is left as null; everything else is validated as non-null per contract).
4. **Parquet conversion** — write as Hive-partitioned Parquet by `order_year` / `order_month`.
5. **Upload to MinIO** — push the partitioned Parquet tree to the bucket/prefix above using credentials from `.env`.

## Credentials
See `.env.sample` in this folder — copy to `.env` and fill in real values before running `docker compose up`.
