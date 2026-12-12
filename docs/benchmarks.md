# skystream benchmark

- Date: 2026-12-12T18:54:35Z
- Host: Apple M2, 8 cores, Darwin 27.2.0 arm64, Docker 29.9.3
- Load: 0.01 schema drift, 0.005 malformed, 30s per tier, 4 workers, seed 42
- Path: loadgen -> Redpanda (6 partitions) -> processor -> ClickHouse
- Note: ingestor and dashboard are stopped so counts reflect only the generator.

| Tier (eps) | Produced eps | Persisted eps | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Peak RSS (MB) | CPU (% core) | CH on-disk (MB) | Raw JSON (MB) | Ratio | Reconciliation |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | 5,197 | 5,171 | 7.3 | 8.5 | 91.3 | 184.5 | 43.6 | 12.7 | 18.9 | 20.9 | 1.11x | PASS |
| 20,000 | 19,993 | 19,893 | 8.5 | 18.7 | 202.4 | 510.2 | 47.3 | 27.4 | 75.0 | 83.4 | 1.11x | PASS |

Compression ratio compares raw JSON payload bytes to total on-disk bytes for
`telemetry_events` after `OPTIMIZE ... FINAL`; the on-disk figure includes all
columns and index files. CPU is the process CPU time delta over the run as a
percentage of one core.

Reconciliation:
- 5,000 eps: produced valid 149,245, persisted 149,245; produced corrupt 755, DLQ 755 — **PASS**
- 20,000 eps: produced valid 596,820, persisted 596,820; produced corrupt 2,980, DLQ 2,980 — **PASS**
