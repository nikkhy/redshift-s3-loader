# Redshift S3 Loader

A Python utility for loading data from S3 into Amazon Redshift using the COPY command. Built to simplify common data ingestion patterns: S3 file loading, error handling with STL_LOAD_ERRORS inspection, and idempotent loads using staging tables.

## Features

- **S3 to Redshift COPY**: Loads data directly from S3 files into Redshift tables
- **Staging table pattern**: Loads into a temp staging table first, then upserts into the target to prevent duplicates
- **Error inspection**: Queries STL_LOAD_ERRORS after failures and surfaces the root cause
- **Dry-run mode**: Generates the COPY command without executing, useful for validation
- **Configurable**: Supports CSV, JSON, Parquet formats with delimiter/compression options

## Usage

```python
from src.loader import RedshiftS3Loader

loader = RedshiftS3Loader(
    host="my-cluster.abc123.us-west-2.redshift.amazonaws.com",
    port=5439,
    dbname="analytics",
    user="etl_user",
    password="...",  # or use IAM auth
    iam_role="arn:aws:iam::123456789:role/RedshiftCopyRole",
)

result = loader.load(
    s3_path="s3://data-bucket/events/2026-06-15/",
    target_table="public.user_events",
    file_format="csv",
    delimiter="|",
    primary_key="event_id",
)

print(result)
# LoadResult(rows_loaded=4500, duration_sec=3.2, errors=[])
```

## Running Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```
