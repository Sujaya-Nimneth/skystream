# 0001: Redpanda and ClickHouse over managed queues and operational databases

- Status: Accepted
- Date: 2026-12-13
- Context: live ADS-B ingestion at sustained tens of thousands of events per second

## Context

The pipeline needs three properties that a single database or a classic task
queue does not provide together:

1. Per-aircraft ordering. All updates for one `icao24` must land on the same
   partition, in order, so downstream state is coherent.
2. Replay. A failed or restarted processor must re-read from a committed
   offset without losing the backlog.
3. Concurrent analytical reads. The dashboard and rollup queries must run
   against the same data that is being ingested at high rate.

The local target is one `docker compose up`, so the operational surface has to
stay small.

## Decision

Use Redpanda as the broker and ClickHouse as the sink.

- Redpanda exposes the Kafka protocol, so partitioning by key, consumer
  groups, manual offset commits, and replay come from Kafka semantics. It is a
  single binary with no separate coordination service, which keeps the local
  stack to one broker container.
- ClickHouse `MergeTree` handles high-rate inserts and analytical aggregation
  in the same table. Materialized views maintain `quantilesTDigest` rollups
  without a separate batch job, and columnar compression keeps local disk
  usage predictable.

## Consequences

- Two stateful services to operate, back up, and monitor. Both are containerized
  with health checks and explicit retention.
- ClickHouse merges are asynchronous. Reads that need exact counts use
  `uniqExact` on deterministic IDs; dashboards accept merge lag.
- The Kafka protocol gives the pipeline a clean place to commit offsets only
  after the sink acknowledges a batch (see ADR 0002).
- Local development does not need a managed queue, an external schema registry,
  or a separate OLAP warehouse.

## Alternatives considered

- **RabbitMQ.** Good work-queue semantics, but no partition log, no replay from
  arbitrary offsets, and no consumer-group lag model that maps to the dashboard.
- **Postgres.** A row store at 20k inserts/sec plus concurrent percentile
  rollups needs partitioning, indexes, and a separate aggregation path. It also
  couples broker and analytical workloads.
- **DuckDB.** Excellent for local analytical scans, but it is an embedded
  single-writer engine; it does not provide a concurrent ingest endpoint or a
  durable queue.
- **Managed Kafka plus a managed warehouse.** Correct at production scale, but
  it does not satisfy the one-command local reproducibility goal and adds cloud
  dependencies to every benchmark.
