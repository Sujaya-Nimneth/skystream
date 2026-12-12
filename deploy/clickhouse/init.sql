-- skystream schema, version 1.
-- Executed by the ClickHouse container on first boot and by the processor via
-- ApplySchema. Statements are idempotent.

CREATE DATABASE IF NOT EXISTS skystream;

-- Normalized ADS-B events. ReplacingMergeTree collapses redeliveries using the
-- deterministic event_id in the sorting key; ingested_at_ns is the version.
CREATE TABLE IF NOT EXISTS skystream.telemetry_events
(
    event_id String,
    icao24 LowCardinality(String),
    callsign Nullable(String),
    lat Nullable(Float64),
    lon Nullable(Float64),
    alt_baro_ft Nullable(Int32),
    on_ground Nullable(Bool),
    ground_speed_kt Nullable(Float64),
    track_deg Nullable(Float64),
    vertical_rate_fpm Nullable(Int32),
    squawk Nullable(String),
    raw_json String CODEC(ZSTD(3)),
    event_time DateTime64(3, 'UTC'),
    ingested_at_ns Int64,
    persisted_at_ns Int64,
    e2e_latency_ms Float64
)
ENGINE = ReplacingMergeTree(ingested_at_ns)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (icao24, event_time, event_id)
TTL toDateTime(event_time) + INTERVAL 7 DAY
SETTINGS index_granularity = 8192;

-- Per-minute latency rollup fed by the materialized view below. Read it with
-- the *Merge combinators, for example:
--   SELECT minute,
--          countMerge(event_count) AS events,
--          quantilesTDigestMerge(0.5, 0.95, 0.99)(latency_quantiles) AS q,
--          maxMerge(max_latency_ms) AS max_ms
--   FROM skystream.latency_rollups_1m
--   GROUP BY minute ORDER BY minute DESC LIMIT 60;
CREATE TABLE IF NOT EXISTS skystream.latency_rollups_1m
(
    minute DateTime64(3, 'UTC'),
    event_count AggregateFunction(count),
    latency_quantiles AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), Float64),
    max_latency_ms AggregateFunction(max, Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMMDD(minute)
ORDER BY minute
TTL toDateTime(minute) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS skystream.latency_rollups_1m_mv
TO skystream.latency_rollups_1m
AS
SELECT
    toStartOfMinute(event_time) AS minute,
    countState() AS event_count,
    quantilesTDigestState(0.5, 0.95, 0.99)(e2e_latency_ms) AS latency_quantiles,
    maxState(e2e_latency_ms) AS max_latency_ms
FROM skystream.telemetry_events
GROUP BY minute;

-- Schema drift detected while normalizing inbound messages.
CREATE TABLE IF NOT EXISTS skystream.schema_drift_events
(
    drift_time DateTime64(3, 'UTC'),
    field_path String,
    drift_kind Enum8('new_field' = 1, 'type_mismatch' = 2, 'missing_required' = 3, 'null_spike' = 4),
    expected_type LowCardinality(String),
    observed_type LowCardinality(String),
    sample_value String CODEC(ZSTD(3)),
    occurrence_count UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(drift_time)
ORDER BY (drift_time, field_path, drift_kind)
TTL toDateTime(drift_time) + INTERVAL 30 DAY;

-- Messages that could not be processed. Raw payloads are truncated to 8 KiB
-- before insert; payload_bytes preserves the original size.
CREATE TABLE IF NOT EXISTS skystream.dlq_events
(
    failed_at DateTime64(3, 'UTC'),
    topic LowCardinality(String),
    kafka_partition Int32,
    kafka_offset Int64,
    consumer_group LowCardinality(String),
    error_category LowCardinality(String),
    error_message String CODEC(ZSTD(3)),
    raw_payload String CODEC(ZSTD(3)),
    payload_bytes UInt32,
    truncated Bool
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(failed_at)
ORDER BY (failed_at, topic, kafka_partition, kafka_offset)
TTL toDateTime(failed_at) + INTERVAL 14 DAY;
