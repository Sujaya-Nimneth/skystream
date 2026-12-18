# Skystream reliability and measurement plan

Reviewed `testing-main` at `1643bb7` on 2026-12-18. This plan covers the local Go, Redpanda and ClickHouse pipeline. The findings below describe the original revision.

**Start with Kafka topic selection and replay identity.** Both can affect which observations survive recovery. Keep the existing three-writer flush barrier, manual commits and per-aircraft partitioning. The current interfaces and injected clocks support most of the regression tests below.

## Implementation status

Steps 1–5 are implemented. The [upgrade notes](../README.md#upgrading) describe
identity compatibility, configuration and metric changes. The Docker suites
now run in disposable projects. See the [benchmark](benchmarks.md) and
[chaos](chaos.md) results. The remaining operational trade-off is that open
drift windows remain in memory and may be lost on an abrupt process exit.

## Original review evidence and limits

- `make ci`, uncached coverage tests, schema microbenchmarks, both Compose configuration checks, shell syntax checks and JavaScript syntax checks passed. The dashboard, ingestor and processor commands have no direct tests. Most gaps below occur where components are wired together.
- Temporary Go tests used the existing fakes, an HTTP test server and a Kafka client configured without polling. Separate fixtures exercised the reporting sections of the shell scripts. These probes ran outside the tracked test suite. Add permanent regression tests with each fix.
- Docker's daemon was unavailable. No live broker commits, ClickHouse queries, container restarts or sustained load runs were verified. The benchmark and chaos scripts currently delete the raw topic and truncate local tables. Run them only in an isolated stack.
- The accepted [storage](adr/0001-redpanda-and-clickhouse-over-managed-queues.md), [delivery](adr/0002-at-least-once-manual-commit-and-replacing-mergetree.md) and [drift](adr/0003-streaming-schema-drift-with-cooldown-dedup.md) decisions remain the baseline. The event ID implementation diverges from the delivery decision.

## 1. Protect routing and replay identity · P0

### 1A. Use one raw topic throughout the processor

**Reproduced.** With `SKYSTREAM_KAFKA_RAW_TOPIC=alt.raw`, the client subscribed to `telemetry.raw`. [ConsumerOptions](../internal/kafka/kafka.go) hardcodes the default. The [commit adapter](../cmd/processor/main.go) builds commits for the configured topic. Under an override this can advance an unrelated partition or replay the default topic after restart.

- Pass the resolved raw topic into the consumer options. Keep the single-topic model and reject records from an unexpected topic before processing. Test the default, environment override and CLI precedence at the command boundary.
- **Done when** an isolated two-topic test processes only the selected topic, commits its next offset after sink success and leaves the same group's offsets on the unselected topic untouched. Restart the same group and verify no acknowledged batch repeats in a clean shutdown.
- **Rollout** — For any group previously run with a custom topic, capture offsets for both topics and reconcile with persisted events before resuming. A code fix cannot repair earlier commits. Do not reset offsets automatically.

### 1B. Define one event identity and timestamp policy

**Reproduced.** Two observations with identical aircraft, observation time and position age but different latitudes received the same [ID](../internal/adsb/envelope.go). They share the full [replacement key](../deploy/clickhouse/init.sql). Conversely, replaying one [bare Kafka record](../internal/processor/processor.go) without `now` after advancing the clock changed its ID. The [normalizer](../internal/schema/normalize.go) also assumes seconds where the live parser accepts milliseconds.

- Consolidate identity generation across live, synthetic, loadgen and normalization paths. Hash normalized aircraft, stable observation time and payload bytes as specified in ADR 0002. Decide explicitly whether overlapping regions should deduplicate the same observation before including source in the hash.
- Carry Kafka record time into the bare path. For missing observation time, use stable record metadata and include topic, partition and offset to distinguish separate identical messages. Keep both event time and ID stable on replay. Handle missing metadata explicitly. Share bounded seconds/milliseconds conversion.
- Deploy readers first. Preserve valid IDs already in envelopes, then switch producers. Keep existing rows intact. Document that regenerating historical messages with the new algorithm can create a second identity.
- **Done when** two different payloads survive a merge, replaying a stored envelope or bare record twice produces one logical row, and two separate identical bare messages remain distinct. Include legacy envelopes, milliseconds, invalid timestamps and the existing 1,100-record storm fixture.

## 2. Make failure tests enforce their results · P1

This work can start alongside step 1. Complete it before using benchmark results to approve later changes.

- **Reproduced** — [Benchmark reporting](../scripts/bench.sh) printed FAIL and exited zero. [Outage reconciliation](../scripts/chaos_test.sh) printed PASS with one corrupt input and zero DLQ rows. The storm report also exited zero on FAIL. Collect all failures and return nonzero after emitting the report. Check both scenarios, each tier and the expected storm counts of 50 new-field observations, 50 type mismatches and one null-threshold crossing. Replace fixed readiness sleeps with bounded waits on actual offsets and outputs.
- Compare unique telemetry IDs and distinct DLQ source coordinates within each test run. Report replay duplicates separately, as ADR 0002 permits them. Verify both ClickHouse and Kafka DLQ delivery if step 3 makes both mandatory. Include negative fixtures for a missing record, a duplicate masking a missing record, unexpected drift and a timeout.
- [Isolate the suites](../scripts/lib.sh) with disposable volumes, unique service names and ports. Fixed container names currently prevent isolation by Compose project name alone. Restrict cleanup to test resources and stop background samplers on every exit. Add a short synthetic integration job to CI. Keep sustained load and outage tests opt-in.
- **Done when** each negative fixture fails the command, positive fixtures pass, and interrupted runs leave the developer's topics, volumes and running services untouched.

## 3. Close delivery gaps · P1

| Finding | Implementation and acceptance test |
| --- | --- |
| [Kafka delivery](../internal/kafka/producer.go) is asynchronous. A fake publisher with a deferred failure saw zero flush calls before [the processor](../internal/processor/processor.go) committed offset 10 for a batch through offset 9. | Recommended policy — require broker acknowledgement for DLQ records alongside ClickHouse. Await delivery once per affected batch, including shutdown and revocation. A late failure must leave the affected input replayable. Surface ingestor delivery failures while running and distinguish queued from acknowledged counts. |
| [Drift summaries](../internal/schema/dedup.go) live in memory after input commits. An idle stream can delay a summary indefinitely and a crash can lose it. | Keep drift diagnostic under ADR 0003. Add a timer independent of polling, retain failed emissions for retry and document crash semantics. Test a single drift followed by silence and a failed publish. If crash durability is required, persist pending observations before commit as a separate design change. |
| [All three writer configurations](../cmd/processor/main.go) omit the [retry budget](../internal/clickhouse/writer.go). One transient failure produced one attempt and one pending row. | Configure bounded retries and a deadline for foreground flushes. Test transient recovery, permanent failure, cancellation and exhaustion. No offset may advance while a required acknowledgement is outstanding. |
| [Lost and revoked partitions](../cmd/processor/main.go) use the same drain callback. Shutdown can start before the poll loop exits. | Separate ownership loss from revocation, scope commits to owned partitions and stop and join polling before closing writers. Test slow sends, group reassignment, HTTP listener failure and SIGTERM. Verify replay and no stale commits with two consumers. |
| [Auto-mode probing](../internal/adsb/client.go) discards the first snapshot but caches its ETag. The first real fetch returned 304 and zero rows in a test server fixture. | Deliver the probe result once or isolate probe cache state. Update the validator only after successful parsing. Check initial 200 then 304, malformed 200 followed by recovery, and cancellation. |

## 4. Correct operational metrics · P1

1. **Aircraft state.** [Flight totals](../internal/dashboard/queries.go) mix distinct aircraft with ground observations. Three ground reports from one aircraft and one airborne report from another imply two active and three grounded. Select one latest row per aircraft with a deterministic tie-breaker and preserve nullable state. Use the same row for altitude and status. Test repeated reports, takeoff, landing, missing altitude and out-of-order arrivals in ClickHouse. The two-aircraft fixture must return one grounded and one airborne. Ground, airborne and unknown counts must sum to active aircraft.
2. **Latency.** [Processor timestamps](../cmd/processor/main.go) are assigned [before Send](../internal/clickhouse/writer.go). The reported end-to-end metric excludes the send and acknowledgement. Record acknowledged latency after successful send in Prometheus. Label stored values and historical benchmarks as pre-send latency. If the dashboard needs acknowledgement percentiles, store a separate post-send aggregate. Verify a delayed send increases acknowledged latency and a failed send contributes no success sample.
3. **Dashboard freshness.** [Lag failures](../internal/dashboard/store.go) fall back to zero. [The UI](../internal/dashboard/static/app.js) marks an open stream live even when snapshots stop. Show unavailable lag separately from zero and mark stale data by last successful frame. Preserve expanded DLQ and drift details across refreshes. Test outage, recovery and multiple updates with a row open.

## 5. Improve reproducibility and configuration · P2

- [Load generation](../cmd/loadgen/main.go) emitted 25 records in 250 ms for one continuous worker targeting 1 event/s. Allocate a shared elapsed-time budget with fractional carry and propagate worker errors. Test 1, 101, 5,000 and 20,000 events/s with one and four workers using a fake clock. The [benchmark](../scripts/bench.sh) divides persisted rows by generator runtime even if the consumer is still draining at generator shutdown. Report generation rate and rate through final drain separately.
- The configured ClickHouse database reaches the connection, but [writes](../internal/clickhouse/writer.go) and [reads](../internal/dashboard/queries.go) explicitly target `skystream`. Use the selected database consistently and document schema initialization, or reject unsupported overrides at startup. Verify against a second database with the default left untouched.
- Correct the README verification command to `make ci`. Refresh benchmark and chaos evidence only after the new checks pass. Keep historical measurements labeled with their original timing definition.

## Release checks

Run `make ci` for each change. Before rollout, execute the isolated custom-topic, replay, outage and storm scenarios. Record input counts, unique outputs, duplicate counts, committed offsets, lag and rejected deliveries. Repeat the two published load tiers with the same seeds and settings. Compare throughput, drain time, memory and latency using like-for-like definitions. Investigate any missing logical record or commit beyond an unacknowledged batch before proceeding.
