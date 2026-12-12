# 0003: Streaming schema drift with cooldown deduplication

- Status: Accepted
- Date: 2026-12-13
- Context: public ADS-B feeds change shape without notice and cannot be held to a registry contract

## Context

Public ADS-B v2 endpoints are not versioned against our consumer. Fields appear,
types change, optional values go null in bursts, and a small number of aircraft
use non-ICAO addresses. A strict Schema Registry style check would reject whole
regional responses or thousands of individual records, dropping live telemetry
because of a diagnostic condition.

Alert volume is the second problem. A single upstream change can affect every
message in a poll cycle. Emitting one alert per message floods the dashboard and
buries the signal.

## Decision

Profile every payload inline and treat drift as a diagnostic, not a fatal
condition.

- Embed a versioned contract at `configs/adsb_v2_schema.json`. It lists expected
  fields, allowed JSON types, legitimate unions such as
  `alt_baro: number | "ground" | null`, required `hex`, and numeric bounds.
- Inspect each raw payload in one byte pass and classify four drift kinds:
  `new_field`, `type_mismatch`, `missing_required`, and `null_spike`.
- Track a rolling null window per watched field (default 1,000 messages, 25%
  threshold) and emit `null_spike` once per crossing until the rate recovers.
- Aggregate identical drift signatures in `internal/schema/dedup.go` over a
  30-second window. A burst of 10,000 identical drifts produces one alert with
  an occurrence count.
- Continue normalizing parseable records. Only malformed envelopes and
  irrecoverable values go to `telemetry.dlq`; drift alone does not stop the
  pipeline.
- Keep a lenient/strict switch for ambiguous strings such as an unknown
  `alt_baro` value. The default processor run is strict and dead-letters the
  record; benchmark and chaos runs use lenient mode to measure raw throughput.

## Consequences

- Upstream changes surface as aggregated alerts while valid telemetry keeps
  flowing.
- The contract is compiled into the binary, so a contract change is a deploy.
  This is intentional: drift alerts should describe a known baseline.
- The null threshold is a heuristic. A genuine field removal produces a
  `null_spike`, not a hard failure; operators decide whether to update the
  contract or the normalizer.
- Deduplication delays a summary until its window closes (or shutdown), which
  trades immediacy for a quiet alert channel.
- The detector is stateful per consumer goroutine and deliberately not shared
  across workers.
