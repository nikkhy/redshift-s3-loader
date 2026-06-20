# Redshift S3 Loader

A Python utility for loading data from S3 into Amazon Redshift using the COPY command. Built to automate common data ingestion patterns: manifest-based loading, error handling with STL_LOAD_ERRORS inspection, and idempotent loads using staging tables.

## Motivation

While working Redshift and QuickSight support cases, I frequently helped customers debug COPY command failures, manifest issues, and data type mismatches. I built this tool to streamline and automate the loading patterns I was repeatedly guiding customers through.

## Features

- **Manifest-based COPY**: Generates and uploads S3 manifests for controlled multi-file loads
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