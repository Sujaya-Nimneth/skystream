# Skystream latency investigation

The control used 5 ms producer linger and serial flushes. The tuned processor
uses 1 ms linger and overlaps Kafka delivery with independent ClickHouse writes.
Both wait for all acknowledgements before committing. Each cell shows the control followed by the tuned result.
Runs used the same generator, seed, duration, host and Docker settings.
Each tier used fresh volumes and waited for partition assignment. No samples
were removed from the start of the run.

| Target events/s | Pre-send p50 (ms) | p95 (ms) | p99 (ms) | Mean through acknowledgement (ms) | Acknowledged within 10 ms |
|---:|---:|---:|---:|---:|---:|
| 5,000 | 7.1 → 2.8 | 8.4 → 5.5 | 91.6 → 84.6 | 12.17 → 8.12 | 88.7% → 95.5% |
| 20,000 | 8.4 → 4.0 | 27.3 → 9.9 | 176.5 → 134.4 | 16.78 → 10.92 | 3.4% → 93.3% |

The earlier 81.8 and 151.8 ms pre-send p95 results did not recur in the
control. Background load is a plausible contributor. During the investigation
macOS reported no thermal or performance warnings via `pmset -g therm`.
There is no temperature record for the original run. One pair of sequential
runs cannot establish thermal causality or isolate the effect of each change.

Startup still matters. In a separate 12-second diagnostic at 20,000 events/s,
the first second's pre-send p95 exceeded 300 ms in both configurations.
The tuned run's remaining one-second p95 values ranged from 4.6 to 7.8 ms.
At 5,000 events/s the short tuned run had a second spike and its overall p95
was 80.6 ms versus 8.5 ms in the short control. Tail improvements vary by run.

The acknowledgement figures use the processor's full Prometheus histogram
after drain. The percentile columns use stored pre-send timestamps. Through-drain
rates include generator container startup and waiting for the zero-lag check.
Shorter linger can increase request volume on other workloads. Processor peak
RSS rose from 46.7 to 49.2 MiB at 5,000 events/s and from 49.5 to 53.5 MiB at
20,000 events/s. CPU moved by less than one percentage point of one core
at either tier.

To repeat the tuned run, use `make bench` with the default settings. Run the
outage test separately to keep the host workload comparable. The control
used the prior serial flush implementation as well as the longer linger.
Changing linger alone will not reproduce that control.

## Tuned run

- Date: 2026-12-18T09:14:33Z
- Host: Apple M2, 8 cores, Darwin 27.3.0 arm64, Docker 29.10.2
- Load: 0.01 schema drift, 0.005 malformed, 30s per tier, 4 workers, seed 42
- Path: loadgen -> Redpanda (6 partitions) -> processor -> ClickHouse
- Note: ingestor and dashboard are excluded so counts reflect only the generator.

- 5000 eps ingest to ClickHouse acknowledgement: mean 8.12 ms, 95.5% within 10 ms
- 5000 eps DLQ unique in ClickHouse / Kafka: 755 / 755 (extra ClickHouse rows: 0)
- 20000 eps ingest to ClickHouse acknowledgement: mean 10.92 ms, 93.3% within 10 ms
- 20000 eps DLQ unique in ClickHouse / Kafka: 2980 / 2980 (extra ClickHouse rows: 0)

| Tier (eps) | Produced eps | Through drain eps | Pre-send p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Peak RSS (MB) | CPU (% core) | CH on-disk (MB) | Raw JSON (MB) | Ratio | Reconciliation |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | 5,000 | 4,825 | 2.8 | 5.5 | 84.6 | 361.2 | 49.2 | 12.0 | 19.0 | 20.9 | 1.10x | PASS |
| 20,000 | 19,997 | 19,276 | 4.0 | 9.9 | 134.4 | 424.6 | 53.5 | 25.9 | 75.9 | 83.5 | 1.10x | PASS |

Compression ratio compares raw JSON payload bytes to total on-disk bytes for
`telemetry_events` after `OPTIMIZE ... FINAL`; the on-disk figure includes all
columns and index files. CPU is the process CPU time delta over the run as a
percentage of one core.

Reconciliation:
- 5,000 eps: produced valid 149,245, persisted 149,245; produced corrupt 755, DLQ 755 — **PASS**
- 20,000 eps: produced valid 597,020, persisted 597,020; produced corrupt 2,980, DLQ 2,980 — **PASS**

## Control run

- Date: 2026-12-18T09:12:57Z
- Host: Apple M2, 8 cores, Darwin 27.3.0 arm64, Docker 29.10.2
- Load: 0.01 schema drift, 0.005 malformed, 30s per tier, 4 workers, seed 42
- Path: loadgen -> Redpanda (6 partitions) -> processor -> ClickHouse
- Note: ingestor and dashboard are excluded so counts reflect only the generator.

- 5000 eps ingest to ClickHouse acknowledgement: mean 12.17 ms, 88.7% within 10 ms
- 5000 eps DLQ unique in ClickHouse / Kafka: 755 / 755 (extra ClickHouse rows: 0)
- 20000 eps ingest to ClickHouse acknowledgement: mean 16.78 ms, 3.4% within 10 ms
- 20000 eps DLQ unique in ClickHouse / Kafka: 2980 / 2980 (extra ClickHouse rows: 0)

| Tier (eps) | Produced eps | Through drain eps | Pre-send p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Peak RSS (MB) | CPU (% core) | CH on-disk (MB) | Raw JSON (MB) | Ratio | Reconciliation |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | 5,000 | 4,766 | 7.1 | 8.4 | 91.6 | 381.5 | 46.7 | 11.2 | 19.0 | 20.9 | 1.10x | PASS |
| 20,000 | 19,999 | 19,028 | 8.4 | 27.3 | 176.5 | 429.7 | 49.5 | 26.5 | 75.9 | 83.5 | 1.10x | PASS |

Compression ratio compares raw JSON payload bytes to total on-disk bytes for
`telemetry_events` after `OPTIMIZE ... FINAL`; the on-disk figure includes all
columns and index files. CPU is the process CPU time delta over the run as a
percentage of one core.

Reconciliation:
- 5,000 eps: produced valid 149,245, persisted 149,245; produced corrupt 755, DLQ 755 — **PASS**
- 20,000 eps: produced valid 597,020, persisted 597,020; produced corrupt 2,980, DLQ 2,980 — **PASS**

## Previous run before investigation

- Date: 2026-12-18T09:01:21Z
- Host: Apple M2, 8 cores, Darwin 27.3.0 arm64, Docker 29.10.2
- Load: 0.01 schema drift, 0.005 malformed, 30s per tier, 4 workers, seed 42
- Path: loadgen -> Redpanda (6 partitions) -> processor -> ClickHouse
- Note: ingestor and dashboard are excluded so counts reflect only the generator.

- 5000 eps DLQ unique in ClickHouse / Kafka: 755 / 755 (extra ClickHouse rows: 0)
- 20000 eps DLQ unique in ClickHouse / Kafka: 2980 / 2980 (extra ClickHouse rows: 0)

| Tier (eps) | Produced eps | Through drain eps | Pre-send p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Peak RSS (MB) | CPU (% core) | CH on-disk (MB) | Raw JSON (MB) | Ratio | Reconciliation |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | 5,000 | 4,675 | 26.1 | 81.8 | 181.9 | 437.6 | 47.0 | 21.0 | 19.2 | 20.9 | 1.09x | PASS |
| 20,000 | 20,001 | 17,349 | 54.2 | 151.8 | 305.2 | 600.1 | 49.9 | 39.4 | 76.1 | 83.5 | 1.10x | PASS |

Compression ratio compares raw JSON payload bytes to total on-disk bytes for
`telemetry_events` after `OPTIMIZE ... FINAL`; the on-disk figure includes all
columns and index files. CPU is the process CPU time delta over the run as a
percentage of one core.

Reconciliation:
- 5,000 eps: produced valid 149,245, persisted 149,245; produced corrupt 755, DLQ 755 — **PASS**
- 20,000 eps: produced valid 597,020, persisted 597,020; produced corrupt 2,980, DLQ 2,980 — **PASS**

## Measurement notes

All latency columns measure ingest to insert preparation. Successful send
latency is available separately in Prometheus. Through-drain throughput divides
unique valid rows by wall time from launching the generator container through
the first zero-lag check, including startup and polling overhead.

## Historical run

The older run below also measured pre-send latency. It divided persisted rows
by generator time alone, omitted drain time and used a rounded rate per worker.
At the 20,000 tier, pre-send p95 rose from 18.7 ms to 151.8 ms and CPU from
27.4% to 39.4% of one core. The new processor waits for broker delivery and
the generator now timestamps each event separately. Several variables changed,
so these runs cannot isolate the cost of either change.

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
