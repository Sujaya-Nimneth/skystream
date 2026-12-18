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

- KPI strip: throughput, p50/p95/p99 pre-send latency, consumer lag, DLQ rate,
  active aircraft.
- Rolling 15-minute latency and throughput chart, updated over SSE every second.
- Schema-drift feed with kind badges, field path, expected/observed type, count,
  and an expandable sample.
- DLQ inspector with error category, partition/offset, message, and payload.

REST endpoints: `/api/summary`, `/api/latency?window=15m`, `/api/drift?limit=50`,
`/api/dlq?limit=25`, `/api/flights/stats`. The live stream is `/api/stream`.

## Delivery model

- Kafka auto-commit is disabled. Offsets are committed only after all three
  ClickHouse writers and the Kafka producer acknowledge the batch. This
  includes DLQ messages and any drift summaries emitted during that batch.
- Event IDs are deterministic, and telemetry uses
  `ReplacingMergeTree(ingested_at_ns)` ordered by
  `(icao24, event_time, event_id)`, so replays collapse on merge.
- A failed ClickHouse flush restores rows to the writer buffer and returns an
  error without committing. Each writer retries transient failures up to three
  times with exponential backoff and jitter within a 30-second send deadline.
- Drift is diagnostic, not fatal. Only malformed or irrecoverable records go to
  the DLQ. Drift alerts are deduplicated over a 30-second window.
- See [ADR 0002](docs/adr/0002-at-least-once-manual-commit-and-replacing-mergetree.md)
  for the exact trade-off.

## Measured performance

On an Apple M2, each tier ran for 30 seconds with four workers, seed 42,
1% drift and 0.5% malformed traffic. Both tiers reconciled every valid record
and every unique DLQ entry in Kafka and ClickHouse.

The following measurements compare 5 ms producer linger and serial flushes
with 1 ms linger and concurrent flushes, in that order.

| Target events/s | Pre-send p50 (ms) | p95 (ms) | p99 (ms) | Mean through acknowledgement (ms) | Acknowledged within 10 ms |
|---:|---:|---:|---:|---:|---:|
| 5,000 | 7.1 → 2.8 | 8.4 → 5.5 | 91.6 → 84.6 | 12.17 → 8.12 | 88.7% → 95.5% |
| 20,000 | 8.4 → 4.0 | 27.3 → 9.9 | 176.5 → 134.4 | 16.78 → 10.92 | 3.4% → 93.3% |

The [benchmark report](docs/benchmarks.md) includes throughput, CPU, memory,
startup spikes and previous runs. The processor advertises readiness after
Kafka partition assignment. Set `SKYSTREAM_KAFKA_PRODUCER_LINGER=5ms` to
restore the longer batching delay for a producer.

## Chaos verification

| Scenario | Evidence | Result |
|---|---|---|
| ClickHouse outage | All 149,234 valid records persisted after a 15-second outage. Both DLQs held 766 unique records. Final lag was zero after seven processor restarts. | PASS |
| Poison and drift storm | All 1,100 valid records persisted. Both DLQs held 20 malformed records. Three drift summaries were emitted with no restarts. | PASS |

During the outage the processor exhausted its retry budget and exited. Compose
restarted it and uncommitted offsets replayed from Kafka. The drift storm
produced 50 new-field observations, 50 type mismatches and one null-threshold
crossing. See the [chaos report](docs/chaos.md) for the individual counts.

## Reproduce

```bash
make ci          # gofmt, vet, race tests and reconciliation checks
node scripts/dashboard_test.js  # stream freshness and expanded rows
make integration # isolated routing, restart, replay and dashboard checks
make bench       # sustained 5k and 20k eps tiers
make chaos       # outage and drift-storm scenarios
```

The Docker test targets require Compose 2.24.4 or newer, Bash, Python 3.11+
and curl. Each run creates a separate project with disposable volumes and
random loopback ports. Cleanup removes only that project. A failed reconciliation
returns a nonzero exit code. The outage test intentionally stops its own sink.

## Upgrading

- Deploy the processor before producers. Existing valid envelope IDs are preserved.
  New producers hash aircraft, observation time and exact payload bytes. Region
  names are excluded so identical overlapping observations collapse. Regenerating
  old envelopes can create a second ID. Replay the original messages when possible.
- Bare records use the Kafka timestamp for ingest time. If observation time is
  absent, the topic, partition and offset distinguish otherwise identical records.
  Missing ingest metadata routes a record to the DLQ.
- If you previously overrode `SKYSTREAM_KAFKA_RAW_TOPIC`, reconcile committed
  offsets on both topics against stored data before resuming. The processor
  never resets previously committed offsets automatically. Provision the custom
  topic first. The CLI `--topic` overrides the environment.
- To use `SKYSTREAM_CLICKHOUSE_DATABASE`, create that database and apply
  [the schema](deploy/clickhouse/init.sql) with its database name substituted
  before starting the processor and dashboard. Both clients use their connection's
  default database. Compose initializes `skystream` on a fresh volume.
- Dashboard latency and legacy columns `persisted_at_ns` and `e2e_latency_ms`
  reflect preparation before the insert is sent. The processor's Prometheus
  histogram `skystream_e2e_latency_ms` measures through successful acknowledgement.
  The UI shows unavailable lag as a dash and marks a stream stale after six seconds.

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
  DLQ metadata may repeat after a replay. Minute rollups count inserts and
  can include replays even after the underlying telemetry rows merge.
- **Drift alerts are summaries.** A signature is emitted when its window closes,
  with idle windows checked every second. A crash can lose in-memory summaries
  for previously committed input. Drift detection is diagnostic.
- **Polling, not push.** The ingestor polls public feeds on an interval with ETag
  revalidation and backoff. It is not a push subscription.
- **Local numbers are local.** The benchmark table describes one laptop, not a
  cluster. It is reproducible, not representative of cloud hardware.
