"""
Integration tests for pfc-archiver-influxdb
============================================
Requires a live InfluxDB 2.x instance.

Setup (run once on the test server):
  docker run -d --name influxdb-test \
    -p 18086:8086 \
    -e DOCKER_INFLUXDB_INIT_MODE=setup \
    -e DOCKER_INFLUXDB_INIT_USERNAME=admin \
    -e DOCKER_INFLUXDB_INIT_PASSWORD=pfc123456 \
    -e DOCKER_INFLUXDB_INIT_ORG=pfc-org \
    -e DOCKER_INFLUXDB_INIT_BUCKET=pfc-test \
    -e DOCKER_INFLUXDB_INIT_ADMIN_TOKEN=pfc-test-token \
    influxdb:2.7

Run:
  python -m pytest tests/test_integration_influxdb.py -v
  python -m pytest tests/test_integration_influxdb.py -v -s   # with stdout
"""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

INFLUX_URL   = os.getenv("INFLUX_URL",         "http://localhost:18086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN",        "pfc-test-token")
INFLUX_ORG   = os.getenv("INFLUX_ORG",          "pfc-org")
INFLUX_BUCKET= os.getenv("INFLUX_BUCKET",       "pfc-test")
MEASUREMENT  = os.getenv("INFLUX_MEASUREMENT",  "pfc_archiver_test")
PFC_BINARY   = os.getenv("PFC_BINARY",          "/usr/local/bin/pfc_jsonl")


def _db_cfg():
    return {
        "url":         INFLUX_URL,
        "token":       INFLUX_TOKEN,
        "org":         INFLUX_ORG,
        "bucket":      INFLUX_BUCKET,
        "measurement": MEASUREMENT,
        "scan_start":  "2020-01-01T00:00:00Z",
    }


def _influx_available():
    try:
        from influxdb_client import InfluxDBClient
        c = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=5_000)
        c.health()
        c.close()
        return True
    except Exception:
        return False


def _pfc_available():
    return os.path.isfile(PFC_BINARY)


@unittest.skipUnless(_influx_available(), "InfluxDB not reachable — skipping integration tests")
@unittest.skipUnless(_pfc_available(),    f"pfc_jsonl not found at {PFC_BINARY} — skipping integration tests")
class TestIntegrationInfluxDB(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        from influxdb_client import InfluxDBClient, WriteOptions
        from influxdb_client.client.write_api import SYNCHRONOUS

        cls.client = InfluxDBClient(
            url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG
        )
        cls.write_api = cls.client.write_api(write_options=SYNCHRONOUS)
        cls._cleanup()

    @classmethod
    def tearDownClass(cls):
        cls._cleanup()
        cls.client.close()

    @classmethod
    def _cleanup(cls):
        """Delete all test data from the measurement."""
        try:
            cls.client.delete_api().delete(
                start="2020-01-01T00:00:00Z",
                stop="2030-01-01T00:00:00Z",
                predicate=f'_measurement="{MEASUREMENT}"',
                bucket=INFLUX_BUCKET,
                org=INFLUX_ORG,
            )
        except Exception:
            pass

    def _write_old_records(self, count=50):
        """Write records older than 90 days for archiving."""
        base_ts = datetime.now(timezone.utc) - timedelta(days=120)
        points  = []
        for i in range(count):
            ts  = base_ts + timedelta(seconds=i)
            lp  = (
                f'{MEASUREMENT},host=server1,region=eu-west-1 '
                f'level="INFO",message="log entry {i}",value={i}.0 '
                f'{int(ts.timestamp())}000000000'
            )
            points.append(lp)

        self.write_api.write(
            bucket=INFLUX_BUCKET,
            org=INFLUX_ORG,
            record="\n".join(points),
            write_precision="ns",
        )
        time.sleep(1)  # let InfluxDB flush the write
        return base_ts, count

    def _write_recent_records(self, count=10):
        """Write records within retention window — should NOT be archived."""
        base_ts = datetime.now(timezone.utc) - timedelta(days=5)
        points  = []
        for i in range(count):
            ts  = base_ts + timedelta(seconds=i)
            lp  = (
                f'{MEASUREMENT},host=server2,region=eu-west-1 '
                f'level="WARN",message="recent {i}",value={i}.0 '
                f'{int(ts.timestamp())}000000000'
            )
            points.append(lp)

        self.write_api.write(
            bucket=INFLUX_BUCKET,
            org=INFLUX_ORG,
            record="\n".join(points),
            write_precision="ns",
        )
        time.sleep(1)
        return count

    def _count_measurement(self) -> int:
        """Count all records in the test measurement."""
        flux = (
            f'from(bucket: "{INFLUX_BUCKET}")\n'
            f'  |> range(start: 2020-01-01T00:00:00Z)\n'
            f'  |> filter(fn: (r) => r._measurement == "{MEASUREMENT}")\n'
            f'  |> count()'
        )
        tables = self.client.query_api().query(flux)
        total  = 0
        for table in tables:
            for record in table.records:
                total += record.get_value() or 0
        return total

    # -------------------------------------------------------------------------

    def test_01_get_partition_ranges_finds_old_data(self):
        from pfc_archiver_influxdb import get_partition_ranges
        self._write_old_records(20)

        partitions = get_partition_ranges(_db_cfg(), retention_days=30, partition_days=30)
        self.assertGreater(len(partitions), 0)
        for from_ts, to_ts in partitions:
            self.assertLess(from_ts, to_ts)

    def test_02_get_partition_ranges_ignores_recent_data(self):
        from pfc_archiver_influxdb import get_partition_ranges
        self._cleanup()
        self._write_recent_records(5)

        partitions = get_partition_ranges(_db_cfg(), retention_days=30, partition_days=30)
        self.assertEqual(partitions, [])

    def test_03_export_partition_to_pfc(self):
        from pfc_archiver_influxdb import get_partition_ranges, export_partition_to_pfc
        self._cleanup()
        base_ts, count = self._write_old_records(30)

        partitions = get_partition_ranges(_db_cfg(), retention_days=30, partition_days=30)
        self.assertGreater(len(partitions), 0)

        from_ts, to_ts = partitions[0]
        with tempfile.TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "test_archive.pfc"
            stats  = export_partition_to_pfc(
                _db_cfg(), from_ts, to_ts, output, PFC_BINARY,
            )
            # Exported rows must be positive (may be < count if first partition)
            self.assertGreater(stats["rows"], 0)
            self.assertTrue(output.exists())
            self.assertGreater(output.stat().st_size, 0)

    def test_04_exported_jsonl_has_correct_fields(self):
        """Each JSONL line must have timestamp, _measurement, _field, _value."""
        from pfc_archiver_influxdb import get_partition_ranges, export_partition_to_pfc
        self._cleanup()
        self._write_old_records(10)

        partitions = get_partition_ranges(_db_cfg(), retention_days=30, partition_days=30)
        from_ts, to_ts = partitions[0]

        with tempfile.TemporaryDirectory() as tmpdir:
            pfc_path  = Path(tmpdir) / "test.pfc"
            jsonl_out = Path(tmpdir) / "verify.jsonl"

            stats = export_partition_to_pfc(
                _db_cfg(), from_ts, to_ts, pfc_path, PFC_BINARY,
            )
            self.assertGreater(stats["rows"], 0)

            # Decompress and inspect
            proc = subprocess.run(
                [PFC_BINARY, "decompress", str(pfc_path), str(jsonl_out)],
                capture_output=True, text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)

            lines = jsonl_out.read_text().strip().split("\n")
            self.assertGreater(len(lines), 0)

            row = json.loads(lines[0])
            self.assertIn("timestamp",    row)
            self.assertIn("_measurement", row)
            self.assertIn("_field",       row)
            self.assertIn("_value",       row)
            self.assertEqual(row["_measurement"], MEASUREMENT)
            # Meta fields must not appear
            self.assertNotIn("_start", row)
            self.assertNotIn("_stop",  row)

    def test_05_verify_archive_row_count_matches(self):
        from pfc_archiver_influxdb import (
            get_partition_ranges, export_partition_to_pfc, verify_archive,
        )
        self._cleanup()
        self._write_old_records(20)

        partitions = get_partition_ranges(_db_cfg(), retention_days=30, partition_days=30)
        from_ts, to_ts = partitions[0]

        with tempfile.TemporaryDirectory() as tmpdir:
            pfc_path = Path(tmpdir) / "test.pfc"
            stats    = export_partition_to_pfc(
                _db_cfg(), from_ts, to_ts, pfc_path, PFC_BINARY,
            )
            result = verify_archive(pfc_path, stats["rows"], PFC_BINARY)
            self.assertTrue(result)

    def test_06_delete_partition_removes_data(self):
        from pfc_archiver_influxdb import (
            get_partition_ranges, export_partition_to_pfc,
            verify_archive, delete_partition,
        )
        self._cleanup()
        self._write_old_records(20)
        self._write_recent_records(5)

        total_before = self._count_measurement()

        partitions  = get_partition_ranges(_db_cfg(), retention_days=30, partition_days=30)
        self.assertGreater(len(partitions), 0)
        from_ts, to_ts = partitions[0]

        with tempfile.TemporaryDirectory() as tmpdir:
            pfc_path = Path(tmpdir) / "test.pfc"
            stats    = export_partition_to_pfc(
                _db_cfg(), from_ts, to_ts, pfc_path, PFC_BINARY,
            )
            verify_archive(pfc_path, stats["rows"], PFC_BINARY)
            delete_partition(_db_cfg(), from_ts, to_ts)

        time.sleep(1)
        total_after = self._count_measurement()
        self.assertLess(total_after, total_before,
                        "Expected fewer records after deletion")

    def test_07_dry_run_does_not_modify_data(self):
        from pfc_archiver_influxdb import archive_cycle
        self._cleanup()
        self._write_old_records(15)

        total_before = self._count_measurement()

        cfg = {
            "db":      _db_cfg(),
            "archive": {
                "retention_days":       30,
                "partition_days":       30,
                "output_dir":           tempfile.gettempdir(),
                "verify":               False,
                "delete_after_archive": True,
                "log_dir":              tempfile.gettempdir(),
            },
        }
        archive_cycle(cfg, pfc_binary=PFC_BINARY, dry_run=True)

        time.sleep(1)
        total_after = self._count_measurement()
        self.assertEqual(total_before, total_after,
                         "Dry-run must not modify data")

    def test_08_full_cycle_export_verify_delete(self):
        from pfc_archiver_influxdb import archive_cycle
        self._cleanup()
        self._write_old_records(25)
        self._write_recent_records(5)

        with tempfile.TemporaryDirectory() as archive_dir, \
             tempfile.TemporaryDirectory() as log_dir:

            cfg = {
                "db":      _db_cfg(),
                "archive": {
                    "retention_days":       30,
                    "partition_days":       30,
                    "output_dir":           archive_dir,
                    "verify":               True,
                    "delete_after_archive": True,
                    "log_dir":              log_dir,
                },
            }
            archive_cycle(cfg, pfc_binary=PFC_BINARY)

            # At least one .pfc file created
            pfc_files = list(Path(archive_dir).glob("*.pfc"))
            self.assertGreater(len(pfc_files), 0)

            # Run log written
            run_log = Path(log_dir) / "archive_runs.jsonl"
            self.assertTrue(run_log.exists())
            entries = [json.loads(l) for l in run_log.read_text().strip().split("\n")]
            statuses = {e["status"] for e in entries}
            self.assertIn("ok", statuses)

        time.sleep(1)
        # Recent records must still be in InfluxDB (not deleted)
        remaining = self._count_measurement()
        # We wrote 5 recent records with 3 fields each = 15 field-records
        # They should remain untouched
        self.assertGreater(remaining, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
