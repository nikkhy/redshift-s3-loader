"""Unit tests for Redshift S3 Loader."""

import json
from unittest.mock import MagicMock, patch, call

import pytest

from src.loader import RedshiftS3Loader, LoadResult


@pytest.fixture
def mock_s3():
    return MagicMock()


@pytest.fixture
def loader(mock_s3):
    return RedshiftS3Loader(
        host="test-cluster.abc.us-west-2.redshift.amazonaws.com",
        port=5439,
        dbname="testdb",
        user="testuser",
        password="testpass",
        iam_role="arn:aws:iam::123456789:role/TestRole",
        s3_client=mock_s3,
    )


class TestBuildCopyCommand:
    def test_csv_format(self, loader):
        cmd = loader._build_copy_command("s3://bucket/data/", "public.events", "csv", "|")

        assert "COPY public.events" in cmd
        assert "FROM 's3://bucket/data/'" in cmd
        assert "IAM_ROLE 'arn:aws:iam::123456789:role/TestRole'" in cmd
        assert "CSV" in cmd
        assert "DELIMITER '|'" in cmd
        assert "IGNOREHEADER 1" in cmd

    def test_json_format(self, loader):
        cmd = loader._build_copy_command("s3://bucket/data.json", "public.events", "json", ",")

        assert "JSON 'auto'" in cmd
        assert "CSV" not in cmd

    def test_parquet_format(self, loader):
        cmd = loader._build_copy_command("s3://bucket/data.parquet", "public.events", "parquet", ",")

        assert "FORMAT AS PARQUET" in cmd

    def test_unsupported_format_raises(self, loader):
        with pytest.raises(ValueError, match="Unsupported format"):
            loader._build_copy_command("s3://b/k", "t", "avro", ",")

    def test_includes_load_options(self, loader):
        cmd = loader._build_copy_command("s3://b/k", "t", "csv", ",")

        assert "BLANKSASNULL" in cmd
        assert "TRUNCATECOLUMNS" in cmd


class TestGenerateManifest:
    def test_generates_manifest_from_s3_objects(self, loader, mock_s3):
        paginator = MagicMock()
        mock_s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {"Contents": [
                {"Key": "data/file1.csv"},
                {"Key": "data/file2.csv"},
            ]}
        ]

        result = loader.generate_manifest("my-bucket", "data/", "manifests/load.manifest")

        assert result == "s3://my-bucket/manifests/load.manifest"
        put_call = mock_s3.put_object.call_args
        body = json.loads(put_call[1]["Body"])
        assert len(body["entries"]) == 2
        assert body["entries"][0]["url"] == "s3://my-bucket/data/file1.csv"
        assert body["entries"][0]["mandatory"] is True

    def test_raises_on_empty_prefix(self, loader, mock_s3):
        paginator = MagicMock()
        mock_s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [{"Contents": []}]

        with pytest.raises(ValueError, match="No objects found"):
            loader.generate_manifest("bucket", "empty/", "manifest.json")

    def test_skips_prefix_key_itself(self, loader, mock_s3):
        paginator = MagicMock()
        mock_s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {"Contents": [
                {"Key": "data/"},  # the prefix itself
                {"Key": "data/file1.csv"},
            ]}
        ]

        loader.generate_manifest("bucket", "data/", "m.json")

        body = json.loads(mock_s3.put_object.call_args[1]["Body"])
        assert len(body["entries"]) == 1


class TestDryRun:
    def test_dry_run_returns_command_without_executing(self, loader):
        result = loader.load(
            s3_path="s3://bucket/data/",
            target_table="public.events",
            file_format="csv",
            dry_run=True,
        )

        assert isinstance(result, LoadResult)
        assert "COPY public.events" in result.copy_command
        assert result.rows_loaded == 0


class TestLoadDirect:
    @patch("src.loader.psycopg2.connect")
    def test_successful_load(self, mock_connect, loader):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.rowcount = 500
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_connect.return_value = mock_conn

        result = loader.load("s3://bucket/data/", "public.events", file_format="csv")

        assert result.rows_loaded == 500
        assert result.errors == []
        mock_conn.commit.assert_called_once()
        mock_conn.close.assert_called_once()

    @patch("src.loader.psycopg2.connect")
    def test_failed_load_returns_errors(self, mock_connect, loader):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = Exception("COPY failed: delimiter not found")
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_connect.return_value = mock_conn

        result = loader.load("s3://bucket/data/", "public.events", file_format="csv")

        assert result.rows_loaded == 0
        assert len(result.errors) > 0
        mock_conn.rollback.assert_called_once()


class TestLoadWithUpsert:
    @patch("src.loader.psycopg2.connect")
    def test_upsert_uses_staging_table(self, mock_connect, loader):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.rowcount = 200
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_connect.return_value = mock_conn

        result = loader.load(
            "s3://bucket/data/", "public.events",
            file_format="csv", primary_key="event_id"
        )

        assert result.rows_loaded == 200
        # Verify staging pattern: CREATE TEMP, COPY, DELETE+INSERT, DROP
        calls = [str(c) for c in mock_cursor.execute.call_args_list]
        combined = " ".join(calls)
        assert "CREATE TEMP TABLE" in combined
        assert "DELETE FROM public.events" in combined
        assert "INSERT INTO public.events" in combined


class TestGetLoadErrors:
    @patch("src.loader.psycopg2.connect")
    def test_parses_stl_load_errors(self, mock_connect, loader):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.fetchall.return_value = [
            ("price    ", "numeric  ", "N/A      ", "Invalid digit found   "),
        ]
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        errors = loader.get_load_errors(mock_conn, limit=5)

        assert len(errors) == 1
        assert "price" in errors[0]
        assert "Invalid digit found" in errors[0]