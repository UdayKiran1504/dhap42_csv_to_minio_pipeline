# Local CSV → MinIO Parquet Ingestion Pipeline
_DHAP-42 epic — Story 1, Story 2, Story 3_

Ingests `amazon_ecommerce_orders` (100,000 rows) from a local CSV, validates
it against a schema contract, transforms it, writes it as Hive-partitioned
Parquet, and uploads it to MinIO via an Airflow DAG.

## Repo layout

```
dags/
  extraction/sample.csv                          # source dataset (Story 1)
  ingestion/
    amazon_ecommerce_orders_to_minio.py           # the Airflow DAG (Story 3)
    pipeline_lib.py                               # shared, testable pipeline logic
ingestion/
  amazon_ecommerce_orders/
    MANIFEST.md                                   # dataset name, paths, target bucket (Story 1)
    .env.sample
config/
  schema_expected.yaml                            # schema contract (Story 1)
images/dataeng/project_1/
  docker-compose.yml                              # Airflow + MinIO stack (Story 2)
  requirements.txt
  .env.sample
tests/
  test_pipeline_standalone.py                     # runs the pipeline logic with no Airflow needed
```

## Run it

```bash
cd images/dataeng/project_1
cp .env.sample .env          # edit if you want non-default creds
docker compose up -d
```

- Airflow UI: http://localhost:8080 (login: `admin` / `admin` from `.env`)
- MinIO console: http://localhost:9001 (login: `minioadmin` / `minioadmin` from `.env`)
- The `mc` init container auto-creates the `dhap-lakehouse` bucket on first `up`.
- In the Airflow UI, unpause and trigger `amazon_ecommerce_orders_to_minio`.

Result: `s3://dhap-lakehouse/amazon_ecommerce_orders/order_year=<yyyy>/order_month=<m>/*.parquet`,
browsable in the MinIO console.

## Pipeline stages (all in `pipeline_lib.py`, called by the DAG)

| Task | Function | Behavior |
|---|---|---|
| a. File check | `check_file_exists` | Fails the DAG if `sample.csv` is missing/empty |
| b. Schema validation | `validate_schema` | Fails the DAG on missing/extra columns or dtype mismatch, vs `config/schema_expected.yaml` |
| c. Transform | `transform` | Strips whitespace, casts types, parses dates, drops PK duplicates |
| d. Parquet conversion | `write_partitioned_parquet` | Hive-partitions by `order_year`/`order_month`, Snappy compression |
| e. Upload to MinIO | `upload_directory_to_minio` | Recursively pushes the partitioned tree to the bucket/prefix in `MANIFEST.md` |

## Verified end-to-end (no shortcuts)

This isn't just written — it was actually executed against the real 100,000-row
dataset before being handed to you:

1. **`tests/test_pipeline_standalone.py`** runs every pipeline function directly
   (file check → schema validation → transform → partitioned Parquet → MinIO
   upload, with MinIO mocked via `moto`) and asserts on row counts, partition
   layout, and a full Parquet read-back. `python tests/test_pipeline_standalone.py` → all pass.
2. **The actual DAG file** was loaded through Airflow's real `DagBag` (zero
   import errors, correct 5-task topological order) and executed end-to-end
   via `DAG.test()` on a real Airflow metadata DB — all 5 tasks reported
   `SUCCESS` and 12 partitioned Parquet files landed in a mocked MinIO bucket.
3. **The failure path was verified too**: feeding the DAG a CSV missing the
   `profit` column causes `schema_validation` to fail immediately with a
   clear `SchemaValidationError`, and the DAG run is marked failed — exactly
   per the "DAG fails on schema mismatch or load error" acceptance criterion.

## Notes / assumptions
- `your_name` / `project_{number}` in the Story 2 path was set to `dataeng/project_1` — rename the `images/dataeng/project_1` folder if you use a different convention.
- MinIO bucket/prefix (`dhap-lakehouse` / `amazon_ecommerce_orders`) is set in `config/schema_expected.yaml` under `target:` — change it there, not in the DAG, since the DAG reads it from the contract.
- `rating` is the only column allowed to be null (cancelled/undelivered orders legitimately have no rating); every other column is enforced non-null by the schema contract.
