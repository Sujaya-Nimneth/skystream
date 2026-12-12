# 0002: At-least-once manual commits with idempotent event IDs

- Status: Accepted
- Date: 2026-12-13
- Context: Kafka offsets and ClickHouse inserts are separate systems with no shared transaction

## Context

The processor reads from `telemetry.raw`, writes micro-batches to ClickHouse,
and must not silently lose records when either side fails. Kafka transactions
and exactly-once semantics would require the sink to participate in the same
transaction or to expose idempotent transactional writes keyed by producer
epoch. ClickHouse does not offer that contract through the native protocol.

The alternative failure modes are:

- Commit offsets before the sink acknowledges: a crash loses records.
- Commit after: a crash redelivers records, so the sink must tolerate
  duplicates.
- Exactly-once: more coordination, fencing, and operational failure modes than
  the workload needs.

## Decision

Use at-least-once delivery with manual commits and storage-side deduplication.

1. Disable Kafka auto-commit. The processor flushes every sink and commits
   `offset + 1` only after all three ClickHouse writers acknowledge their
   batches. A failed flush restores rows to the writer buffer and returns an
   error without committing.
2. Derive `event_id` deterministically from the aircraft, observation time,
   and payload. Redelivery of the same message produces the same ID.
3. Store telemetry in `ReplacingMergeTree(ingested_at_ns)` ordered by
   `(icao24, event_time, event_id)`, so duplicate rows collapse on merge.

The benchmark reconciliation (`produced_valid == persisted_deduped`,
`produced_corrupt == dlq_count`) is the acceptance test for this design.

## Consequences

- Replays and crash recovery can produce duplicate inserts. They are invisible
  after merge and are counted with `uniqExact(event_id)` in benchmarks.
- Consumers of `schema_drift_events` and `dlq_events` must tolerate duplicate
  metadata rows after a replay; these tables are append-only `MergeTree` by
  design because the same poison record may legitimately be observed twice.
- The commit boundary is explicit and testable: no sink acknowledgement, no
  offset commit.
- Throughput stays high because the processor batches inserts instead of
  coordinating a transaction per record.

## Alternatives considered

- **Kafka transactions with `sendOffsetsToTransaction`.** Requires a
  transactional producer and a sink that can commit atomically with the offset;
  ClickHouse cannot.
- **Two-phase commit between Kafka and ClickHouse.** Adds a coordinator,
  recovery log, and failure states without improving the observable guarantee
  beyond idempotent dedup.
- **Commit-before-write.** Simple but violates the zero-silent-loss goal.
