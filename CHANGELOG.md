# Changelog — pfc-archiver-influxdb

## [0.1.0] — 2026-05-05

### Added
- Initial release
- Autonomous archive daemon for InfluxDB 2.x (Flux query language)
- Long-format JSONL export: one line per field-value record (complete, no data loss)
- Partition-based archiving: configurable `partition_days` window per archive file
- Scan via Flux `first()` to find oldest record across all series
- Delete via InfluxDB 2.x Delete API (predicate + time range)
- Local and S3 archive destinations (optional `boto3` dependency)
- Row-count verification before deletion
- JSON run log (`archive_runs.jsonl`)
- `--dry-run` and `--once` CLI flags
- TOML config with `scan_start` override for large buckets
- 30 unit tests (all mocked, no live InfluxDB needed)
- 8 integration tests (require live InfluxDB 2.x + pfc_jsonl binary)
