"""
Redshift S3 Loader

Automates S3-to-Redshift data loading using COPY with manifest support,
staging table upserts, and STL_LOAD_ERRORS inspection on failure.
"""

import json
import logging
import time
from dataclasses import dataclass, field

import boto3
import psycopg2

logger = logging.getLogger(__name__)


@dataclass
class LoadResult:
    rows_loaded: int = 0
    duration_sec: float = 0.0
    errors: list[str] = field(default_factory=list)
    copy_command: str = ""


class RedshiftS3Loader:
    """Loads data from S3 into Redshift with error handling and upsert support."""

    def __init__(self, host: str, port: int, dbname: str, user: str, password: str, iam_role: str,
                 s3_client=None):
        self.conn_params = {
            "host": host,
            "port": port,
            "dbname": dbname,
            "user": user,
            "password": password,
        }
        self.iam_role = iam_role
        self.s3 = s3_client or boto3.client("s3")

    def load(self, s3_path: str, target_table: str, file_format: str = "csv",
             delimiter: str = ",", primary_key: str = None, dry_run: bool = False) -> LoadResult:
        """
        Load data from S3 into a Redshift table.

        If primary_key is provided, uses a staging table + merge (upsert) pattern
        to avoid duplicates. Otherwise does a direct COPY append.

        Args:
            s3_path: S3 URI (prefix or specific file).
            target_table: Fully qualified Redshift table (schema.table).
            file_format: One of csv, json, parquet.
            delimiter: Column delimiter for CSV.
            primary_key: Column for deduplication via upsert. Optional.
            dry_run: If True, returns the COPY command without executing.

        Returns:
            LoadResult with row count, duration, and any errors.
        """
        copy_cmd = self._build_copy_command(s3_path, target_table, file_format, delimiter)

        if dry_run:
            return LoadResult(copy_command=copy_cmd)

        start = time.time()

        if primary_key:
            return self._load_with_upsert(copy_cmd, target_table, primary_key, start)
        return self._load_direct(copy_cmd, target_table, start)

    def generate_manifest(self, bucket: str, prefix: str, manifest_key: str) -> str:
        """
        Lists objects under prefix and creates a COPY manifest file in S3.

        Args:
            bucket: S3 bucket containing data files.
            prefix: Key prefix to list.
            manifest_key: Where to write the manifest JSON.

        Returns:
            Full S3 URI of the manifest file.
        """
        paginator = self.s3.get_paginator("list_objects_v2")
        entries = []

        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"] == prefix:
                    continue
                entries.append({"url": f"s3://{bucket}/{obj['Key']}", "mandatory": True})

        if not entries:
            raise ValueError(f"No objects found under s3://{bucket}/{prefix}")

        manifest = {"entries": entries}
        self.s3.put_object(
            Bucket=bucket,
            Key=manifest_key,
            Body=json.dumps(manifest),
            ContentType="application/json",
        )

        logger.info("Generated manifest with %d entries at s3://%s/%s", len(entries), bucket, manifest_key)
        return f"s3://{bucket}/{manifest_key}"

    def get_load_errors(self, conn, limit: int = 5) -> list[str]:
        """Queries STL_LOAD_ERRORS for recent failures."""
        query = """
            SELECT colname, type, raw_field_value, err_reason
            FROM stl_load_errors
            ORDER BY starttime DESC
            LIMIT %s
        """
        with conn.cursor() as cur:
            cur.execute(query, (limit,))
            rows = cur.fetchall()

        errors = []
        for col, dtype, raw_val, reason in rows:
            errors.append(f"Column '{col.strip()}' ({dtype.strip()}): "
                          f"value='{raw_val.strip()}' - {reason.strip()}")
        return errors

    def _build_copy_command(self, s3_path: str, table: str, file_format: str, delimiter: str) -> str:
        """Constructs the Redshift COPY command string."""
        cmd = f"COPY {table}\nFROM '{s3_path}'\nIAM_ROLE '{self.iam_role}'\n"

        if file_format == "csv":
            cmd += f"CSV\nDELIMITER '{delimiter}'\nIGNOREHEADER 1\nTIMEFORMAT 'auto'\n"
        elif file_format == "json":
            cmd += "JSON 'auto'\nTIMEFORMAT 'auto'\n"
        elif file_format == "parquet":
            cmd += "FORMAT AS PARQUET\n"
        else:
            raise ValueError(f"Unsupported format: {file_format}")

        cmd += "BLANKSASNULL\nTRUNCATECOLUMNS\nCOMPUPDATE OFF\nSTATUPDATE OFF;"
        return cmd

    def _load_direct(self, copy_cmd: str, table: str, start: float) -> LoadResult:
        """Executes COPY directly into the target table."""
        conn = psycopg2.connect(**self.conn_params)
        try:
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute(copy_cmd)
                cur.execute("SELECT pg_last_copy_count();")
                rows = cur.fetchone()[0]
            conn.commit()
            duration = time.time() - start
            logger.info("Loaded %d rows into %s in %.2fs", rows, table, duration)
            return LoadResult(rows_loaded=rows, duration_sec=duration, copy_command=copy_cmd)
        except psycopg2.Error as e:
            conn.rollback()
            errors = self.get_load_errors(conn)
            logger.error("COPY failed: %s", e)
            return LoadResult(errors=errors or [str(e)], copy_command=copy_cmd)
        finally:
            conn.close()

    def _load_with_upsert(self, copy_cmd: str, target_table: str,
                          primary_key: str, start: float) -> LoadResult:
        """
        Loads into a staging table, then merges into target using DELETE+INSERT
        (standard Redshift upsert pattern).
        """
        staging_table = f"staging_{target_table.replace('.', '_')}_{int(time.time())}"
        conn = psycopg2.connect(**self.conn_params)

        try:
            conn.autocommit = False
            with conn.cursor() as cur:
                # Create staging table with same schema
                cur.execute(f"CREATE TEMP TABLE {staging_table} (LIKE {target_table});")

                # COPY into staging
                staging_copy = copy_cmd.replace(f"COPY {target_table}", f"COPY {staging_table}")
                cur.execute(staging_copy)
                cur.execute("SELECT pg_last_copy_count();")
                staged_rows = cur.fetchone()[0]

                # Delete matching rows from target, then insert from staging
                cur.execute(f"""
                    DELETE FROM {target_table}
                    USING {staging_table}
                    WHERE {target_table}.{primary_key} = {staging_table}.{primary_key};
                """)
                cur.execute(f"INSERT INTO {target_table} SELECT * FROM {staging_table};")
                cur.execute(f"DROP TABLE {staging_table};")

            conn.commit()
            duration = time.time() - start
            logger.info("Upserted %d rows into %s in %.2fs", staged_rows, target_table, duration)
            return LoadResult(rows_loaded=staged_rows, duration_sec=duration, copy_command=copy_cmd)
        except psycopg2.Error as e:
            conn.rollback()
            errors = self.get_load_errors(conn)
            logger.error("Upsert failed: %s", e)
            return LoadResult(errors=errors or [str(e)], copy_command=copy_cmd)
        finally:
            conn.close()
