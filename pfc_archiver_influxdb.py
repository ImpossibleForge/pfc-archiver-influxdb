#!/usr/bin/env python3
"""
pfc-archiver-influxdb v0.1.0 — Autonomous cold-storage archive daemon for InfluxDB 2.x
========================================================================================

Watches an InfluxDB 2.x instance for data older than a configurable retention window,
compresses it to PFC format, writes it to local storage or S3, verifies integrity,
and optionally deletes the archived records from the source bucket.

Uses the InfluxDB 2.x HTTP API (influxdb-client, port 8086).

Archive cycle per partition:
  1. SCAN     — find the oldest record in the measurement; build time partitions
  2. EXPORT   — Flux query (long format) → temp JSONL file
  3. COMPRESS — pipe through pfc_jsonl compress -> .pfc + .pfc.bidx
  4. UPLOAD   — copy archive to output_dir (local path or s3://bucket/prefix/)
  5. VERIFY   — decompress and count rows; must match exported count
  6. DELETE   — remove records from source bucket (only if delete_after_archive = true)
  7. LOG      — write JSON run log to log_dir

Export format (long, one JSONL line per field-value record):
  {"timestamp": "2024-01-01T00:00:00Z", "_measurement": "cpu", "_field": "usage_idle",
   "_value": 98.2, "host": "web-01", "region": "eu-west-1"}

Requirements:
  pip install influxdb-client
  pip install tomli   # Python < 3.11 only (3.11+ has tomllib built in)

Usage:
  python pfc_archiver_influxdb.py --config config/influxdb.toml
  python pfc_archiver_influxdb.py --config config/influxdb.toml --dry-run
  python pfc_archiver_influxdb.py --config config/influxdb.toml --once
"""

__version__ = "0.1.0"

import argparse
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from influxdb_client import InfluxDBClient
    from influxdb_client.client.exceptions import InfluxDBError
except ImportError:
    InfluxDBClient  = None  # type: ignore[assignment,misc]
    InfluxDBError   = Exception  # type: ignore[assignment,misc]

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("pfc-archiver-influxdb")

# Keys in a Flux record that are InfluxDB metadata — not written to JSONL as tags.
_FLUX_META = {"_start", "_stop", "_measurement", "_field", "_value", "_time", "result", "table"}


# ---------------------------------------------------------------------------
# Config loader
# ---------------------------------------------------------------------------

def load_config(path: str) -> dict:
    """Load TOML config file. Returns dict."""
    try:
        import tomllib
    except ImportError:
        try:
            import tomli as tomllib  # type: ignore[no-redef]
        except ImportError:
            raise ImportError(
                "tomllib not available. On Python < 3.11: pip install tomli"
            )

    with open(path, "rb") as f:
        cfg = tomllib.load(f)

    required = [
        ("db", "url"),
        ("db", "token"),
        ("db", "org"),
        ("db", "bucket"),
        ("db", "measurement"),
        ("archive", "retention_days"),
        ("archive", "output_dir"),
    ]
    for section, key in required:
        if section not in cfg or key not in cfg[section]:
            raise ValueError(f"Missing required config: [{section}] {key}")

    return cfg


# ---------------------------------------------------------------------------
# Database connector (InfluxDB 2.x via HTTP, influxdb-client)
# ---------------------------------------------------------------------------

def _client(db_cfg: dict) -> "InfluxDBClient":
    """Create an InfluxDBClient from [db] config section."""
    if InfluxDBClient is None:
        log.error("influxdb-client not installed. Run: pip install influxdb-client")
        sys.exit(1)

    return InfluxDBClient(
        url=db_cfg["url"],
        token=db_cfg["token"],
        org=db_cfg["org"],
        timeout=30_000,
    )


# ---------------------------------------------------------------------------
# Scan: find oldest record → build partition list
# ---------------------------------------------------------------------------

def get_partition_ranges(db_cfg: dict, retention_days: int, partition_days: int) -> list:
    """
    Find the oldest record in the measurement and build time partitions up to
    (now - retention_days). Returns list of (from_ts, to_ts) tuples.

    Uses Flux first() to find the oldest record per series, then picks the
    global minimum across all series.
    """
    bucket      = db_cfg["bucket"]
    measurement = db_cfg["measurement"]
    scan_start  = db_cfg.get("scan_start", "1970-01-01T00:00:00Z")
    cutoff_ts   = datetime.now(timezone.utc) - timedelta(days=retention_days)

    flux = (
        f'from(bucket: "{bucket}")\n'
        f'  |> range(start: {scan_start})\n'
        f'  |> filter(fn: (r) => r._measurement == "{measurement}")\n'
        f'  |> first()'
    )

    influx = _client(db_cfg)
    try:
        tables  = influx.query_api().query(flux)
        min_ts  = None
        for table in tables:
            for record in table.records:
                t = record.get_time()
                if t is not None and (min_ts is None or t < min_ts):
                    min_ts = t
    finally:
        influx.close()

    if min_ts is None:
        log.info("Measurement is empty or no data found — nothing to archive")
        return []

    if min_ts >= cutoff_ts:
        log.info(
            f"Oldest record ({min_ts.date()}) is within retention window "
            f"(cutoff {cutoff_ts.date()}) — nothing to archive"
        )
        return []

    partitions = []
    current    = min_ts.replace(hour=0, minute=0, second=0, microsecond=0)

    while current < cutoff_ts:
        next_ts = current + timedelta(days=partition_days)
        if next_ts > cutoff_ts:
            next_ts = cutoff_ts
        partitions.append((current, next_ts))
        current = next_ts

    log.info(
        f"Found {len(partitions)} partition(s) to archive "
        f"(oldest={min_ts.date()}, cutoff={cutoff_ts.date()})"
    )
    return partitions


# ---------------------------------------------------------------------------
# Export: InfluxDB partition → JSONL → PFC
# ---------------------------------------------------------------------------

def export_partition_to_pfc(
    db_cfg: dict,
    from_ts: datetime,
    to_ts: datetime,
    output_path: Path,
    pfc_binary: str,
    dry_run: bool = False,
) -> dict:
    """
    Export one time partition from InfluxDB → PFC archive (long format).

    Long format: one JSONL line per field-value record.
    Each line: {"timestamp": ..., "_measurement": ..., "_field": ..., "_value": ..., <tags>}

    Returns: {"rows": int, "jsonl_mb": float, "output_mb": float, "ratio_pct": float}
    """
    bucket      = db_cfg["bucket"]
    measurement = db_cfg["measurement"]

    from_rfc = from_ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    to_rfc   = to_ts.strftime("%Y-%m-%dT%H:%M:%SZ")

    flux = (
        f'from(bucket: "{bucket}")\n'
        f'  |> range(start: {from_rfc}, stop: {to_rfc})\n'
        f'  |> filter(fn: (r) => r._measurement == "{measurement}")'
    )

    if dry_run:
        log.info(
            f"  [DRY-RUN] would export: "
            f"{from_ts.date()} → {to_ts.date()} → {output_path.name}"
        )
        return {"rows": 0, "jsonl_mb": 0, "output_mb": 0, "ratio_pct": 0}

    log.info(f"  Exporting {from_ts.date()} → {to_ts.date()} ...")

    influx    = _client(db_cfg)
    tmp_fd, tmp_jsonl = tempfile.mkstemp(suffix=".jsonl", prefix="pfc_arch_")
    os.close(tmp_fd)

    row_count   = 0
    jsonl_bytes = 0

    try:
        tables = influx.query_api().query(flux)

        with open(tmp_jsonl, "w", encoding="utf-8") as fout:
            for table in tables:
                for record in table.records:
                    ts  = record.get_time()
                    val = record.get_value()

                    row = {
                        "timestamp":    ts.isoformat() if ts else None,
                        "_measurement": record.get_measurement(),
                        "_field":       record.get_field(),
                        "_value":       val.isoformat() if isinstance(val, datetime) else val,
                    }
                    # Include tags (all non-meta keys)
                    for key, v in record.values.items():
                        if key not in _FLUX_META:
                            row[key] = v.isoformat() if isinstance(v, datetime) else v

                    line         = json.dumps(row, ensure_ascii=False) + "\n"
                    jsonl_bytes += len(line.encode("utf-8"))
                    row_count   += 1
                    fout.write(line)

                    if row_count % 500_000 == 0 and row_count > 0:
                        log.info(
                            f"    {row_count:,} rows  "
                            f"({jsonl_bytes / 1_048_576:.1f} MiB) ..."
                        )

        influx.close()

        log.info(
            f"  Exported {row_count:,} rows  "
            f"({jsonl_bytes / 1_048_576:.1f} MiB JSONL) — compressing ..."
        )

        if row_count == 0 or jsonl_bytes == 0:
            log.info("  No data in partition range — skipping.")
            return {
                "rows": 0, "jsonl_mb": 0.0, "output_mb": 0.0,
                "ratio_pct": 0.0, "output": str(output_path), "skipped": True,
            }

        output_path.parent.mkdir(parents=True, exist_ok=True)
        proc = subprocess.run(
            [pfc_binary, "compress", tmp_jsonl, str(output_path)],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"pfc_jsonl compress failed: {proc.stderr.strip()}")

        jsonl_mb  = jsonl_bytes / 1_048_576
        output_mb = output_path.stat().st_size / 1_048_576
        ratio_pct = (output_mb / jsonl_mb * 100) if jsonl_mb > 0 else 0.0

        log.info(
            f"  ✓ {row_count:,} rows  |  "
            f"JSONL {jsonl_mb:.1f} MiB → PFC {output_mb:.1f} MiB  "
            f"({ratio_pct:.1f}%)  →  {output_path.name}"
        )

        return {
            "rows":      row_count,
            "jsonl_mb":  jsonl_mb,
            "output_mb": output_mb,
            "ratio_pct": ratio_pct,
        }

    except Exception:
        influx.close()
        raise
    finally:
        if os.path.exists(tmp_jsonl):
            os.unlink(tmp_jsonl)


# ---------------------------------------------------------------------------
# Upload: copy .pfc + .bidx to S3 or local destination
# ---------------------------------------------------------------------------

def upload_archive(local_pfc: Path, archive_cfg: dict, dry_run: bool = False) -> bool:
    """
    Copy the .pfc (and .pfc.bidx index) to the configured destination.

    Supports:
      output_dir = "s3://my-bucket/cold-storage/"   → S3 upload
      output_dir = "/mnt/nas/pfc-archives/"         → local copy
    """
    dest       = archive_cfg.get("output_dir", ".")
    local_bidx = Path(str(local_pfc) + ".bidx")

    if dest.startswith("s3://"):
        s3_path = dest[5:]
        bucket, _, prefix = s3_path.partition("/")
        prefix = prefix.rstrip("/")

        key_pfc  = f"{prefix}/{local_pfc.name}"  if prefix else local_pfc.name
        key_bidx = f"{prefix}/{local_bidx.name}" if prefix else local_bidx.name

        if dry_run:
            log.info(f"  [DRY-RUN] would upload: s3://{bucket}/{key_pfc}")
            return True

        try:
            import boto3
        except ImportError:
            log.error("boto3 required for S3 upload: pip install boto3")
            raise

        kwargs = {}
        if archive_cfg.get("s3_region"):
            kwargs["region_name"] = archive_cfg["s3_region"]
        if archive_cfg.get("s3_endpoint"):
            kwargs["endpoint_url"] = archive_cfg["s3_endpoint"]
        if archive_cfg.get("s3_access_key"):
            kwargs["aws_access_key_id"]     = archive_cfg["s3_access_key"]
            kwargs["aws_secret_access_key"] = archive_cfg["s3_secret_key"]

        s3 = boto3.client("s3", **kwargs)
        log.info(f"  Uploading s3://{bucket}/{key_pfc} ...")
        s3.upload_file(str(local_pfc), bucket, key_pfc)
        if local_bidx.exists():
            s3.upload_file(str(local_bidx), bucket, key_bidx)
            log.info(f"  Uploading s3://{bucket}/{key_bidx}  (index)")
        log.info("  ✓ S3 upload complete")

    else:
        dest_dir = Path(dest)
        dest_dir.mkdir(parents=True, exist_ok=True)

        if dry_run:
            log.info(f"  [DRY-RUN] would copy to: {dest_dir}")
            return True

        shutil.copy2(local_pfc, dest_dir / local_pfc.name)
        if local_bidx.exists():
            shutil.copy2(local_bidx, dest_dir / local_bidx.name)
        log.info(f"  ✓ Copied to {dest_dir}")

    return True


# ---------------------------------------------------------------------------
# Verify: row count in PFC == rows exported
# ---------------------------------------------------------------------------

def verify_archive(local_pfc: Path, expected_rows: int, pfc_binary: str) -> bool:
    """
    Verify the PFC archive by counting rows (decompress + count JSONL lines).
    Returns True if counts match. Raises on mismatch.
    """
    log.info(f"  Verifying {local_pfc.name} (expected {expected_rows:,} rows) ...")

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_out = Path(tmpdir) / "verify.jsonl"

        proc = subprocess.run(
            [pfc_binary, "decompress", str(local_pfc), str(tmp_out)],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"Decompression failed during verify: {proc.stderr.strip()}"
            )

        with open(tmp_out, encoding="utf-8") as fv:
            actual_rows = sum(1 for _ in fv)

    if actual_rows != expected_rows:
        raise RuntimeError(
            f"VERIFY FAILED: exported {expected_rows:,} rows, "
            f"archive contains {actual_rows:,} rows"
        )

    log.info(f"  ✓ Verified: {actual_rows:,} rows match")
    return True


# ---------------------------------------------------------------------------
# Delete: remove archived partition from source bucket
# ---------------------------------------------------------------------------

def delete_partition(
    db_cfg: dict,
    from_ts: datetime,
    to_ts: datetime,
    dry_run: bool = False,
):
    """
    Delete the archived time range from InfluxDB using the Delete API.

    InfluxDB 2.x does not support SQL DELETE. The Delete API removes all
    records in [from_ts, to_ts) matching the measurement predicate.
    """
    bucket      = db_cfg["bucket"]
    org         = db_cfg["org"]
    measurement = db_cfg["measurement"]
    predicate   = f'_measurement="{measurement}"'

    if dry_run:
        log.info(
            f"  [DRY-RUN] would delete {from_ts.date()} → {to_ts.date()} "
            f"from bucket '{bucket}' measurement '{measurement}'"
        )
        return

    log.info(
        f"  Deleting {from_ts.date()} → {to_ts.date()} "
        f"from bucket '{bucket}' measurement '{measurement}' ..."
    )

    influx = _client(db_cfg)
    try:
        influx.delete_api().delete(
            start=from_ts,
            stop=to_ts,
            predicate=predicate,
            bucket=bucket,
            org=org,
        )
        log.info("  ✓ Records deleted from source bucket")
    finally:
        influx.close()


# ---------------------------------------------------------------------------
# Archive run log
# ---------------------------------------------------------------------------

def write_run_log(log_dir: str, partition: dict):
    """Append a JSON log entry for this archive run."""
    log_dir  = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / "archive_runs.jsonl"

    entry = {
        "ts": datetime.now(timezone.utc).isoformat(),
        **partition,
    }
    with open(log_file, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")


# ---------------------------------------------------------------------------
# Main archive loop
# ---------------------------------------------------------------------------

def archive_cycle(cfg: dict, pfc_binary: str, dry_run: bool = False):
    """
    One full archive cycle:
      1. Find old partitions
      2. For each: export → upload → verify → delete → log
    """
    db_cfg   = cfg["db"]
    arch_cfg = cfg["archive"]

    retention_days = int(arch_cfg["retention_days"])
    partition_days = int(arch_cfg.get("partition_days", 30))
    verify_enabled = arch_cfg.get("verify", True)
    delete_enabled = arch_cfg.get("delete_after_archive", False)
    log_dir        = arch_cfg.get("log_dir", "./archive_logs")
    measurement    = db_cfg["measurement"]

    try:
        partitions = get_partition_ranges(db_cfg, retention_days, partition_days)
    except Exception as exc:
        log.error(f"Scan failed — could not query InfluxDB: {exc}")
        return

    if not partitions:
        log.info("No partitions to archive — sleeping until next cycle")
        return

    for from_ts, to_ts in partitions:
        date_str = from_ts.strftime("%Y%m%d")
        date_end = to_ts.strftime("%Y%m%d")
        pfc_name = f"{measurement}__{date_str}__{date_end}.pfc"

        with tempfile.TemporaryDirectory(prefix="pfc_arch_") as tmpdir:
            local_pfc = Path(tmpdir) / pfc_name

            log.info(f"\n── Partition {from_ts.date()} → {to_ts.date()} ──")

            try:
                stats = export_partition_to_pfc(
                    db_cfg, from_ts, to_ts, local_pfc,
                    pfc_binary, dry_run=dry_run,
                )
            except Exception as exc:
                log.error(f"  EXPORT FAILED: {exc}")
                continue

            if dry_run:
                continue

            if stats.get("rows", 0) == 0:
                log.info("  Empty partition — skipping upload/delete")
                continue

            try:
                upload_archive(local_pfc, arch_cfg, dry_run=dry_run)
            except Exception as exc:
                log.error(f"  UPLOAD FAILED: {exc}")
                continue

            if verify_enabled and not dry_run:
                try:
                    verify_archive(local_pfc, stats["rows"], pfc_binary)
                except Exception as exc:
                    log.error(f"  VERIFY FAILED — skipping delete: {exc}")
                    write_run_log(log_dir, {
                        "status":      "verify_failed",
                        "measurement": measurement,
                        "from_ts":     from_ts.isoformat(),
                        "to_ts":       to_ts.isoformat(),
                        "error":       str(exc),
                    })
                    continue

            if delete_enabled and not dry_run:
                try:
                    delete_partition(db_cfg, from_ts, to_ts, dry_run=dry_run)
                except Exception as exc:
                    log.error(f"  DELETE FAILED: {exc}")
                    write_run_log(log_dir, {
                        "status":      "delete_failed",
                        "measurement": measurement,
                        "from_ts":     from_ts.isoformat(),
                        "to_ts":       to_ts.isoformat(),
                        "error":       str(exc),
                    })
                    continue

            write_run_log(log_dir, {
                "status":      "ok",
                "measurement": measurement,
                "from_ts":     from_ts.isoformat(),
                "to_ts":       to_ts.isoformat(),
                **stats,
                "deleted":     delete_enabled,
            })

    log.info("\nCycle complete.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        prog="pfc-archiver-influxdb",
        description="Automated PFC cold-storage archiving daemon for InfluxDB 2.x",
    )
    parser.add_argument(
        "--config", "-c",
        required=True, metavar="FILE",
        help="Path to TOML config file",
    )
    parser.add_argument(
        "--dry-run", "-n",
        action="store_true",
        help="Simulate run: find partitions but do not export, upload, or delete",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one archive cycle then exit (no daemon loop)",
    )
    parser.add_argument(
        "--pfc-binary",
        default=None, metavar="PATH",
        help="Path to pfc_jsonl binary (default: auto-detect)",
    )
    parser.add_argument(
        "--version", action="version", version=f"pfc-archiver-influxdb {__version__}"
    )
    args = parser.parse_args()

    cfg = load_config(args.config)

    pfc_binary = args.pfc_binary
    if not pfc_binary:
        import shutil as _shutil
        pfc_binary = _shutil.which("pfc_jsonl") or "/usr/local/bin/pfc_jsonl"
    if not os.path.isfile(pfc_binary):
        log.error(
            f"pfc_jsonl binary not found at: {pfc_binary}\n"
            "Install: https://github.com/ImpossibleForge/pfc-jsonl/releases"
        )
        sys.exit(1)

    interval_s = int(cfg.get("daemon", {}).get("interval_seconds", 3600))

    log.info(f"pfc-archiver-influxdb {__version__} starting  |  config: {args.config}")
    log.info(
        f"InfluxDB: {cfg['db']['url']}  org: {cfg['db']['org']}"
        f"  bucket: {cfg['db']['bucket']}  measurement: {cfg['db']['measurement']}"
        f"  retention: {cfg['archive']['retention_days']}d"
    )
    if args.dry_run:
        log.info("DRY-RUN mode — no data will be moved or deleted")

    running = {"ok": True}

    def _stop(sig, frame):
        log.info("Signal received — shutting down after current cycle")
        running["ok"] = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT,  _stop)

    while running["ok"]:
        try:
            archive_cycle(cfg, pfc_binary, dry_run=args.dry_run)
        except Exception as exc:
            log.error(f"Cycle failed: {exc}", exc_info=True)

        if args.once or not running["ok"]:
            break

        log.info(f"Next cycle in {interval_s}s  (Ctrl-C to stop)")
        for _ in range(interval_s):
            if not running["ok"]:
                break
            time.sleep(1)

    log.info("pfc-archiver-influxdb stopped.")


if __name__ == "__main__":
    main()
