"""
Tests for pfc-archiver-influxdb
=================================
All tests run without a live InfluxDB instance — influxdb-client is mocked.
Run with:  python -m pytest tests/ -v
           python -m unittest discover -s tests -v
"""

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch, call

sys.path.insert(0, str(Path(__file__).parent.parent))

from pfc_archiver_influxdb import (
    load_config,
    _client,
    get_partition_ranges,
    export_partition_to_pfc,
    upload_archive,
    verify_archive,
    delete_partition,
    write_run_log,
    archive_cycle,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_cfg(overrides=None):
    """Minimal valid config dict for testing."""
    cfg = {
        "db": {
            "url":         "http://localhost:8086",
            "token":       "test-token",
            "org":         "test-org",
            "bucket":      "test-bucket",
            "measurement": "logs",
        },
        "archive": {
            "retention_days":       30,
            "partition_days":       30,
            "output_dir":           "./test-archives/",
            "verify":               True,
            "delete_after_archive": False,
            "log_dir":              "./test-logs/",
        },
        "daemon": {"interval_seconds": 3600},
    }
    if overrides:
        for section, vals in overrides.items():
            cfg.setdefault(section, {}).update(vals)
    return cfg


def _utc(year, month, day):
    return datetime(year, month, day, tzinfo=timezone.utc)


def _make_mock_record(ts, measurement="logs", field="level", value="INFO", tags=None):
    """Create a mock Flux record."""
    record = MagicMock()
    record.get_time.return_value       = ts
    record.get_measurement.return_value = measurement
    record.get_field.return_value      = field
    record.get_value.return_value      = value
    base_values = {
        "_time":        ts,
        "_measurement": measurement,
        "_field":       field,
        "_value":       value,
        "_start":       ts,
        "_stop":        ts,
        "result":       "_result",
        "table":        0,
    }
    if tags:
        base_values.update(tags)
    record.values = base_values
    return record


def _make_mock_tables(records):
    """Wrap records into mock tables list as influxdb-client returns."""
    table  = MagicMock()
    table.records = records
    return [table]


# ---------------------------------------------------------------------------
# load_config
# ---------------------------------------------------------------------------

class TestLoadConfig(unittest.TestCase):

    def _write_toml(self, content: str) -> str:
        fd, path = tempfile.mkstemp(suffix=".toml")
        with os.fdopen(fd, "w") as f:
            f.write(content)
        return path

    def test_valid_config(self):
        path = self._write_toml("""
[db]
url         = "http://localhost:8086"
token       = "mytoken"
org         = "myorg"
bucket      = "mybucket"
measurement = "logs"
[archive]
retention_days = 30
output_dir     = "./out/"
""")
        cfg = load_config(path)
        self.assertEqual(cfg["db"]["url"], "http://localhost:8086")
        self.assertEqual(cfg["archive"]["retention_days"], 30)
        os.unlink(path)

    def test_missing_url(self):
        path = self._write_toml("""
[db]
token = "t" org = "o" bucket = "b" measurement = "m"
[archive]
retention_days = 30
output_dir = "./out/"
""")
        with self.assertRaises((ValueError, Exception)):
            load_config(path)
        os.unlink(path)

    def test_missing_token(self):
        path = self._write_toml("""
[db]
url = "http://localhost:8086"
org = "o"
bucket = "b"
measurement = "m"
[archive]
retention_days = 30
output_dir = "./out/"
""")
        with self.assertRaises(ValueError):
            load_config(path)
        os.unlink(path)

    def test_missing_measurement(self):
        path = self._write_toml("""
[db]
url   = "http://localhost:8086"
token = "t"
org   = "o"
bucket = "b"
[archive]
retention_days = 30
output_dir = "./out/"
""")
        with self.assertRaises(ValueError):
            load_config(path)
        os.unlink(path)

    def test_missing_retention_days(self):
        path = self._write_toml("""
[db]
url = "http://localhost:8086"
token = "t"
org = "o"
bucket = "b"
measurement = "m"
[archive]
output_dir = "./out/"
""")
        with self.assertRaises(ValueError):
            load_config(path)
        os.unlink(path)

    def test_missing_output_dir(self):
        path = self._write_toml("""
[db]
url = "http://localhost:8086"
token = "t"
org = "o"
bucket = "b"
measurement = "m"
[archive]
retention_days = 30
""")
        with self.assertRaises(ValueError):
            load_config(path)
        os.unlink(path)


# ---------------------------------------------------------------------------
# _client
# ---------------------------------------------------------------------------

class TestClient(unittest.TestCase):

    @patch("pfc_archiver_influxdb.InfluxDBClient")
    def test_client_called_with_correct_args(self, mock_cls):
        db_cfg = _make_cfg()["db"]
        _client(db_cfg)
        mock_cls.assert_called_once_with(
            url="http://localhost:8086",
            token="test-token",
            org="test-org",
            timeout=30_000,
        )

    @patch("pfc_archiver_influxdb.InfluxDBClient", None)
    def test_client_fails_without_library(self):
        with self.assertRaises(SystemExit):
            _client(_make_cfg()["db"])


# ---------------------------------------------------------------------------
# get_partition_ranges
# ---------------------------------------------------------------------------

class TestGetPartitionRanges(unittest.TestCase):

    @patch("pfc_archiver_influxdb._client")
    def test_empty_measurement(self, mock_client):
        influx = MagicMock()
        influx.query_api.return_value.query.return_value = []
        mock_client.return_value = influx

        result = get_partition_ranges(_make_cfg()["db"], retention_days=30, partition_days=30)
        self.assertEqual(result, [])

    @patch("pfc_archiver_influxdb._client")
    def test_no_old_data(self, mock_client):
        recent = datetime.now(timezone.utc) - timedelta(days=5)
        records = [_make_mock_record(recent)]
        influx = MagicMock()
        influx.query_api.return_value.query.return_value = _make_mock_tables(records)
        mock_client.return_value = influx

        result = get_partition_ranges(_make_cfg()["db"], retention_days=30, partition_days=30)
        self.assertEqual(result, [])

    @patch("pfc_archiver_influxdb._client")
    def test_one_partition(self, mock_client):
        old_ts  = _utc(2024, 1, 1)
        records = [_make_mock_record(old_ts)]
        influx  = MagicMock()
        influx.query_api.return_value.query.return_value = _make_mock_tables(records)
        mock_client.return_value = influx

        result = get_partition_ranges(_make_cfg()["db"], retention_days=30, partition_days=30)
        self.assertGreaterEqual(len(result), 1)
        self.assertEqual(result[0][0].date(), old_ts.date())

    @patch("pfc_archiver_influxdb._client")
    def test_multiple_partitions(self, mock_client):
        old_ts  = _utc(2024, 1, 1)
        records = [_make_mock_record(old_ts)]
        influx  = MagicMock()
        influx.query_api.return_value.query.return_value = _make_mock_tables(records)
        mock_client.return_value = influx

        result = get_partition_ranges(_make_cfg()["db"], retention_days=30, partition_days=7)
        self.assertGreater(len(result), 1)
        for from_ts, to_ts in result:
            self.assertLess(from_ts, to_ts)

    @patch("pfc_archiver_influxdb._client")
    def test_picks_global_minimum_across_series(self, mock_client):
        # Simulate two series where second is older — should pick the older one
        older_ts  = _utc(2023, 6, 1)
        newer_ts  = _utc(2024, 1, 1)
        records   = [_make_mock_record(newer_ts), _make_mock_record(older_ts)]
        influx    = MagicMock()
        influx.query_api.return_value.query.return_value = _make_mock_tables(records)
        mock_client.return_value = influx

        result = get_partition_ranges(_make_cfg()["db"], retention_days=30, partition_days=30)
        self.assertGreater(len(result), 0)
        self.assertEqual(result[0][0].date(), older_ts.date())


# ---------------------------------------------------------------------------
# export_partition_to_pfc
# ---------------------------------------------------------------------------

class TestExportPartitionToPfc(unittest.TestCase):

    def _dates(self):
        return _utc(2024, 1, 1), _utc(2024, 2, 1)

    def test_dry_run(self):
        from_ts, to_ts = self._dates()
        with tempfile.TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "out.pfc"
            result = export_partition_to_pfc(
                _make_cfg()["db"], from_ts, to_ts, output,
                pfc_binary="/usr/bin/pfc_jsonl", dry_run=True,
            )
        self.assertEqual(result["rows"], 0)

    @patch("pfc_archiver_influxdb._client")
    def test_empty_partition(self, mock_client):
        influx = MagicMock()
        influx.query_api.return_value.query.return_value = []
        mock_client.return_value = influx

        from_ts, to_ts = self._dates()
        with tempfile.TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "out.pfc"
            result = export_partition_to_pfc(
                _make_cfg()["db"], from_ts, to_ts, output,
                pfc_binary="/usr/bin/pfc_jsonl",
            )
        self.assertEqual(result["rows"], 0)
        self.assertTrue(result.get("skipped"))

    @patch("subprocess.run")
    @patch("pfc_archiver_influxdb._client")
    def test_export_success(self, mock_client, mock_subprocess):
        ts      = _utc(2024, 1, 15)
        records = [
            _make_mock_record(ts, field="level",   value="INFO"),
            _make_mock_record(ts, field="message", value="hello"),
        ]
        influx  = MagicMock()
        influx.query_api.return_value.query.return_value = _make_mock_tables(records)
        mock_client.return_value = influx

        mock_proc = MagicMock()
        mock_proc.returncode = 0
        mock_subprocess.return_value = mock_proc

        from_ts, to_ts = self._dates()
        with tempfile.TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "out.pfc"
            output.write_bytes(b"fake-pfc-content")
            result = export_partition_to_pfc(
                _make_cfg()["db"], from_ts, to_ts, output,
                pfc_binary="/usr/bin/pfc_jsonl",
            )
        self.assertEqual(result["rows"], 2)
        self.assertIn("jsonl_mb", result)

    @patch("subprocess.run")
    @patch("pfc_archiver_influxdb._client")
    def test_compress_fails_raises(self, mock_client, mock_subprocess):
        ts      = _utc(2024, 1, 15)
        records = [_make_mock_record(ts)]
        influx  = MagicMock()
        influx.query_api.return_value.query.return_value = _make_mock_tables(records)
        mock_client.return_value = influx

        mock_proc = MagicMock()
        mock_proc.returncode = 1
        mock_proc.stderr     = "compress error"
        mock_subprocess.return_value = mock_proc

        from_ts, to_ts = self._dates()
        with tempfile.TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "out.pfc"
            with self.assertRaises(RuntimeError):
                export_partition_to_pfc(
                    _make_cfg()["db"], from_ts, to_ts, output,
                    pfc_binary="/usr/bin/pfc_jsonl",
                )

    @patch("subprocess.run")
    @patch("pfc_archiver_influxdb._client")
    def test_tags_included_in_jsonl(self, mock_client, mock_subprocess):
        ts      = _utc(2024, 1, 15)
        records = [_make_mock_record(ts, tags={"host": "server1", "region": "eu-west-1"})]
        influx  = MagicMock()
        influx.query_api.return_value.query.return_value = _make_mock_tables(records)
        mock_client.return_value = influx

        mock_proc = MagicMock()
        mock_proc.returncode = 0
        mock_subprocess.return_value = mock_proc

        written_lines = []
        original_open = open

        def mock_open_fn(path, mode="r", **kwargs):
            if "w" in mode and str(path).endswith(".jsonl"):
                import io
                class _Writer:
                    def write(self, s): written_lines.append(s)
                    def __enter__(self): return self
                    def __exit__(self, *a): pass
                return _Writer()
            return original_open(path, mode, **kwargs)

        from_ts, to_ts = self._dates()
        with tempfile.TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "out.pfc"
            output.write_bytes(b"fake")
            with patch("builtins.open", side_effect=mock_open_fn):
                export_partition_to_pfc(
                    _make_cfg()["db"], from_ts, to_ts, output,
                    pfc_binary="/usr/bin/pfc_jsonl",
                )

        if written_lines:
            row = json.loads(written_lines[0])
            self.assertIn("timestamp", row)
            self.assertIn("host", row)
            self.assertEqual(row["host"], "server1")
            self.assertNotIn("_start", row)
            self.assertNotIn("_stop", row)


# ---------------------------------------------------------------------------
# upload_archive
# ---------------------------------------------------------------------------

class TestUploadArchive(unittest.TestCase):

    def test_local_copy(self):
        with tempfile.TemporaryDirectory() as src_dir, \
             tempfile.TemporaryDirectory() as dst_dir:
            pfc = Path(src_dir) / "test.pfc"
            pfc.write_bytes(b"pfc-data")
            upload_archive(pfc, {"output_dir": dst_dir})
            self.assertTrue((Path(dst_dir) / "test.pfc").exists())

    def test_local_copy_with_bidx(self):
        with tempfile.TemporaryDirectory() as src_dir, \
             tempfile.TemporaryDirectory() as dst_dir:
            pfc  = Path(src_dir) / "test.pfc"
            bidx = Path(src_dir) / "test.pfc.bidx"
            pfc.write_bytes(b"pfc-data")
            bidx.write_bytes(b"bidx-data")
            upload_archive(pfc, {"output_dir": dst_dir})
            self.assertTrue((Path(dst_dir) / "test.pfc.bidx").exists())

    def test_local_dry_run_does_not_copy(self):
        with tempfile.TemporaryDirectory() as src_dir, \
             tempfile.TemporaryDirectory() as dst_dir:
            pfc = Path(src_dir) / "test.pfc"
            pfc.write_bytes(b"pfc-data")
            upload_archive(pfc, {"output_dir": dst_dir}, dry_run=True)
            self.assertFalse((Path(dst_dir) / "test.pfc").exists())

    @patch("boto3.client")
    def test_s3_upload(self, mock_boto):
        s3_mock = MagicMock()
        mock_boto.return_value = s3_mock
        with tempfile.TemporaryDirectory() as src_dir:
            pfc = Path(src_dir) / "test.pfc"
            pfc.write_bytes(b"pfc-data")
            upload_archive(pfc, {"output_dir": "s3://my-bucket/cold/", "s3_region": "eu-west-1"})
        s3_mock.upload_file.assert_called()

    def test_s3_dry_run(self):
        with tempfile.TemporaryDirectory() as src_dir:
            pfc = Path(src_dir) / "test.pfc"
            pfc.write_bytes(b"pfc-data")
            result = upload_archive(pfc, {"output_dir": "s3://bucket/prefix/"}, dry_run=True)
            self.assertTrue(result)


# ---------------------------------------------------------------------------
# verify_archive
# ---------------------------------------------------------------------------

class TestVerifyArchive(unittest.TestCase):

    @patch("subprocess.run")
    def test_verify_success(self, mock_subprocess):
        with tempfile.TemporaryDirectory() as tmpdir:
            pfc = Path(tmpdir) / "test.pfc"
            pfc.write_bytes(b"fake")

            def fake_run(cmd, **kwargs):
                Path(cmd[3]).write_text('{"a":1}\n{"b":2}\n')
                m = MagicMock()
                m.returncode = 0
                return m

            mock_subprocess.side_effect = fake_run
            result = verify_archive(pfc, expected_rows=2, pfc_binary="/usr/bin/pfc_jsonl")
            self.assertTrue(result)

    @patch("subprocess.run")
    def test_verify_mismatch_raises(self, mock_subprocess):
        with tempfile.TemporaryDirectory() as tmpdir:
            pfc = Path(tmpdir) / "test.pfc"
            pfc.write_bytes(b"fake")

            def fake_run(cmd, **kwargs):
                Path(cmd[3]).write_text('{"a":1}\n')
                m = MagicMock()
                m.returncode = 0
                return m

            mock_subprocess.side_effect = fake_run
            with self.assertRaises(RuntimeError):
                verify_archive(pfc, expected_rows=5, pfc_binary="/usr/bin/pfc_jsonl")

    @patch("subprocess.run")
    def test_verify_decompress_fails(self, mock_subprocess):
        mock_proc = MagicMock()
        mock_proc.returncode = 1
        mock_proc.stderr     = "decompress error"
        mock_subprocess.return_value = mock_proc

        with tempfile.TemporaryDirectory() as tmpdir:
            pfc = Path(tmpdir) / "test.pfc"
            pfc.write_bytes(b"fake")
            with self.assertRaises(RuntimeError):
                verify_archive(pfc, expected_rows=1, pfc_binary="/usr/bin/pfc_jsonl")


# ---------------------------------------------------------------------------
# delete_partition
# ---------------------------------------------------------------------------

class TestDeletePartition(unittest.TestCase):

    def test_dry_run_no_connection(self):
        cfg = _make_cfg()["db"]
        delete_partition(cfg, _utc(2024, 1, 1), _utc(2024, 2, 1), dry_run=True)

    @patch("pfc_archiver_influxdb._client")
    def test_delete_calls_delete_api(self, mock_client):
        influx      = MagicMock()
        delete_api  = MagicMock()
        influx.delete_api.return_value = delete_api
        mock_client.return_value = influx

        cfg = _make_cfg()["db"]
        delete_partition(cfg, _utc(2024, 1, 1), _utc(2024, 2, 1))

        delete_api.delete.assert_called_once()
        call_kwargs = delete_api.delete.call_args[1]
        self.assertIn("logs", call_kwargs.get("predicate", ""))
        self.assertEqual(call_kwargs.get("bucket"),  "test-bucket")
        self.assertEqual(call_kwargs.get("org"),     "test-org")

    @patch("pfc_archiver_influxdb._client")
    def test_delete_time_range_correct(self, mock_client):
        influx      = MagicMock()
        delete_api  = MagicMock()
        influx.delete_api.return_value = delete_api
        mock_client.return_value = influx

        from_ts = _utc(2024, 1, 1)
        to_ts   = _utc(2024, 2, 1)
        delete_partition(_make_cfg()["db"], from_ts, to_ts)

        call_kwargs = delete_api.delete.call_args[1]
        self.assertEqual(call_kwargs["start"], from_ts)
        self.assertEqual(call_kwargs["stop"],  to_ts)


# ---------------------------------------------------------------------------
# write_run_log
# ---------------------------------------------------------------------------

class TestWriteRunLog(unittest.TestCase):

    def test_creates_log_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            write_run_log(tmpdir, {"status": "ok", "measurement": "logs", "rows": 1000})
            log_file = Path(tmpdir) / "archive_runs.jsonl"
            self.assertTrue(log_file.exists())
            entry = json.loads(log_file.read_text().strip())
            self.assertEqual(entry["status"], "ok")
            self.assertEqual(entry["rows"],   1000)

    def test_appends_multiple_entries(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            write_run_log(tmpdir, {"status": "ok", "rows": 100})
            write_run_log(tmpdir, {"status": "ok", "rows": 200})
            lines = (Path(tmpdir) / "archive_runs.jsonl").read_text().strip().split("\n")
            self.assertEqual(len(lines), 2)


# ---------------------------------------------------------------------------
# archive_cycle
# ---------------------------------------------------------------------------

class TestArchiveCycle(unittest.TestCase):

    @patch("pfc_archiver_influxdb.get_partition_ranges", return_value=[])
    def test_no_partitions(self, _):
        archive_cycle(_make_cfg(), pfc_binary="/usr/bin/pfc_jsonl")

    @patch("pfc_archiver_influxdb.get_partition_ranges", side_effect=Exception("DB down"))
    def test_scan_fails_gracefully(self, _):
        archive_cycle(_make_cfg(), pfc_binary="/usr/bin/pfc_jsonl")

    @patch("pfc_archiver_influxdb.write_run_log")
    @patch("pfc_archiver_influxdb.verify_archive", return_value=True)
    @patch("pfc_archiver_influxdb.upload_archive", return_value=True)
    @patch("pfc_archiver_influxdb.export_partition_to_pfc")
    @patch("pfc_archiver_influxdb.get_partition_ranges")
    def test_full_cycle_success(self, mock_partitions, mock_export,
                                mock_upload, mock_verify, mock_log):
        mock_partitions.return_value = [(_utc(2024, 1, 1), _utc(2024, 2, 1))]
        mock_export.return_value = {
            "rows": 5000, "jsonl_mb": 10.0, "output_mb": 1.0, "ratio_pct": 10.0
        }
        archive_cycle(_make_cfg(), pfc_binary="/usr/bin/pfc_jsonl")
        mock_export.assert_called_once()
        mock_upload.assert_called_once()
        mock_verify.assert_called_once()
        mock_log.assert_called_once()
        self.assertEqual(mock_log.call_args[0][1]["status"], "ok")

    @patch("pfc_archiver_influxdb.upload_archive")
    @patch("pfc_archiver_influxdb.export_partition_to_pfc", side_effect=Exception("fail"))
    @patch("pfc_archiver_influxdb.get_partition_ranges")
    def test_export_fails_continues(self, mock_partitions, mock_export, mock_upload):
        mock_partitions.return_value = [(_utc(2024, 1, 1), _utc(2024, 2, 1))]
        archive_cycle(_make_cfg(), pfc_binary="/usr/bin/pfc_jsonl")
        mock_upload.assert_not_called()

    @patch("pfc_archiver_influxdb.write_run_log")
    @patch("pfc_archiver_influxdb.delete_partition")
    @patch("pfc_archiver_influxdb.verify_archive", return_value=True)
    @patch("pfc_archiver_influxdb.upload_archive", return_value=True)
    @patch("pfc_archiver_influxdb.export_partition_to_pfc")
    @patch("pfc_archiver_influxdb.get_partition_ranges")
    def test_delete_called_when_enabled(self, mock_partitions, mock_export,
                                        mock_upload, mock_verify, mock_delete, mock_log):
        mock_partitions.return_value = [(_utc(2024, 1, 1), _utc(2024, 2, 1))]
        mock_export.return_value = {
            "rows": 100, "jsonl_mb": 1.0, "output_mb": 0.1, "ratio_pct": 10.0
        }
        cfg = _make_cfg({"archive": {"delete_after_archive": True}})
        archive_cycle(cfg, pfc_binary="/usr/bin/pfc_jsonl")
        mock_delete.assert_called_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
