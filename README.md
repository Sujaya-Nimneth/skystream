# skystream

Live ADS-B telemetry pipeline: poll public aircraft feeds, detect schema drift,
quarantine poison messages, micro-batch into ClickHouse, and inspect the whole
path from one embedded dashboard.

## Why

Public ADS-B feeds are high-rate, keyed by aircraft, occasionally malformed, and
change shape without notice. Two failure modes matter:

- A single bad field must not discard an entire regional response.
- A Kafka offset must never advance past a ClickHouse batch that was not
  acknowledged.

skystream keeps ingestion moving, routes only unparseable records to a DLQ, and
commits offsets after the sink confirms the batch. Every component is local and
starts with one command.

## Architecture

```mermaid
flowchart LR
  F[ADS-B v2 feeds] --> I[ingestor]
  G[loadgen] --> R[(Redpanda<br/>telemetry.raw · 6 partitions)]
  I --> R
  R --> P[processor<br/>drift detector + normalizer]
  P -->|micro-batch| C[(ClickHouse<br/>events + 1m rollups)]
  P -->|drift alerts| SD[(telemetry.schema_drift)]
  P -->|poison pills| DQ[(telemetry.dlq)]
  SD --> C
  DQ --> C
  C --> H[dashboard]
  R -. consumer lag .-> H
  H -->|REST + SSE| B[browser :8080]
```

The ingestor wraps each aircraft object in a telemetry envelope and publishes it
keyed by `icao24`. The processor profiles the raw payload against an embedded
contract, aggregates drift alerts, normalizes valid records, and flushes three
ClickHouse writers before committing offsets. The dashboard reads ClickHouse and
Kafka consumer-group metadata; it never talks to the processor.

## Quickstart

Requires Docker with Compose v2 and about 4 GB of free memory.

```bash
docker compose up --build
```

Open <http://localhost:8080>. There is no login and no frontend build step.

The first boot creates the Redpanda topics and applies
`deploy/clickhouse/init.sql`. The ingestor polls `api.adsb.lol` and falls back to
a deterministic synthetic feed if the network is unavailable. To stop:

```bash
docker compose down
```

Add `-v` to remove the ClickHouse and Redpanda volumes.

## Dashboard

- KPI strip: throughput, p50/p95/p99 end-to-end latency, consumer lag, DLQ rate,
  active aircraft.
- Rolling 15-minute latency and throughput chart, updated over SSE every second.
- Schema-drift feed with kind badges, field path, expected/observed type, count,
  and an expandable sample.
- DLQ inspector with error category, partition/offset, message, and payload.

REST endpoints: `/api/summary`, `/api/latency?window=15m`, `/api/drift?limit=50`,
`/api/dlq?limit=25`, `/api/flights/stats`. The live stream is `/api/stream`.

## Delivery model

- Kafka auto-commit is disabled. Offsets are committed only after all three
  ClickHouse writers acknowledge the batch.
- Event IDs are deterministic, and telemetry uses
  `ReplacingMergeTree(ingested_at_ns)` ordered by
  `(icao24, event_time, event_id)`, so replays collapse on merge.
- A failed ClickHouse flush restores rows to the writer buffer and returns an
  error without committing. Bounded retries use exponential backoff with jitter.
- Drift is diagnostic, not fatal. Only malformed or irrecoverable records go to
  the DLQ. Drift alerts are deduplicated over a 30-second window.
- See [ADR 0002](docs/adr/0002-at-least-once-manual-commit-and-replacing-mergetree.md)
  for the exact trade-off.

## Measured performance

Measured on a local Apple M2 (8 cores), Darwin 27.2.0 arm64, Docker 29.9.3.
Each tier ran for 30 seconds with 1% schema drift and 0.5% malformed payloads,
four loadgen workers, seed 42. The ingestor and dashboard were stopped so counts
reflect only the generator. Processor ran with lenient normalization and a
dedicated consumer group.

| Tier (eps) | Produced eps | Persisted eps | p50 | p95 | p99 | max | Peak RSS | CPU | CH on-disk | Raw JSON | Ratio | Reconciliation |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | 5,197 | 5,171 | 7.3 ms | 8.5 ms | 91.3 ms | 184.5 ms | 43.6 MB | 12.7% | 18.9 MB | 20.9 MB | 1.11x | PASS |
| 20,000 | 19,993 | 19,893 | 8.5 ms | 18.7 ms | 202.4 ms | 510.2 ms | 47.3 MB | 27.4% | 75.0 MB | 83.4 MB | 1.11x | PASS |

Exact reconciliation:

- 5,000 eps: 149,245 valid produced, 149,245 persisted; 755 corrupt produced,
  755 DLQ.
- 20,000 eps: 596,820 valid produced, 596,820 persisted; 2,980 corrupt produced,
  2,980 DLQ.

CPU is process CPU time over the run as a percentage of one core. The storage
ratio compares raw JSON payload bytes to total on-disk bytes for
`telemetry_events` after `OPTIMIZE ... FINAL`; the on-disk figure includes all
columns and index files, so small string payloads compress modestly. The raw
report is in [docs/benchmarks.md](docs/benchmarks.md).

## Chaos verification

| Scenario | Evidence | Result |
|---|---|---|
| ClickHouse outage | 15s outage at 5,000 eps; 149,234 valid produced and persisted; 766 corrupt produced and dead-lettered; final lag 0; 8 processor restart cycles | PASS |
| Poison + drift storm | 1,100 valid records persisted; 20/20 malformed records in DLQ; 100 drift events collapsed to 3 aggregated alerts; 0 processor restarts | PASS |

During the outage the processor exhausts its retry budget and exits; the Compose
restart policy brings it back, and uncommitted offsets replay from Kafka. The
final counts prove no valid record was lost. The drift storm injected
`new_field`, `type_mismatch`, and `null_spike` signatures; the 30-second dedup
window produced one row per signature instead of one per event. The raw report
is in [docs/chaos.md](docs/chaos.md).

## Reproduce

```bash
make test     # gofmt, vet, race tests
make bench    # sustained 5k and 20k eps tiers
make chaos    # outage and drift-storm scenarios
```

`bench` and `chaos` are destructive to the local dev state: they stop the
ingestor and dashboard, delete and recreate `telemetry.raw`, truncate the
ClickHouse tables, and restore the normal stack afterward. Both scripts use
`scripts/bench.override.yml`, which runs the processor with lenient
normalization and a benchmark consumer group on port 8081 for Prometheus
scraping.

## Architecture decisions

- [0001: Redpanda and ClickHouse over managed queues and operational databases](docs/adr/0001-redpanda-and-clickhouse-over-managed-queues.md)
- [0002: At-least-once manual commits with idempotent event IDs](docs/adr/0002-at-least-once-manual-commit-and-replacing-mergetree.md)
- [0003: Streaming schema drift with cooldown deduplication](docs/adr/0003-streaming-schema-drift-with-cooldown-dedup.md)

## Layout

```
cmd/ingestor       ADS-B poller and envelope producer
cmd/processor      drift detection, DLQ routing, ClickHouse batching, offsets
cmd/dashboard      REST, SSE, embedded UI
cmd/loadgen        deterministic load and chaos generator
internal/adsb      live client, synthetic feed, envelope
internal/schema    contract, detector, dedup, normalizer
internal/processor pipeline and offset safety
internal/clickhouse micro-batch writers and DDL helpers
internal/metrics   Prometheus counters and rolling latency trackers
deploy/clickhouse  schema and materialized views
configs            embedded versioned ADS-B contract
scripts            benchmark and chaos suites
```

## Trade-offs

- **Single-node local stack.** Redpanda and ClickHouse run as one container each.
  Production needs replication, resource isolation, and backups; the local stack
  optimizes for a reproducible demo and benchmark.
- **At-least-once, not exactly-once.** Replays can duplicate inserts. Deterministic
  IDs and `ReplacingMergeTree` remove telemetry duplicates on merge; drift and
  DLQ metadata may repeat after a replay.
- **Drift alerts are summaries.** A signature is emitted when its window closes,
  so a quiet stream can delay an alert until the next window or shutdown.
- **Polling, not push.** The ingestor polls public feeds on an interval with ETag
  revalidation and backoff. It is not a push subscription.
- **Local numbers are local.** The benchmark table describes one laptop, not a
  cluster. It is reproducible, not representative of cloud hardware.
