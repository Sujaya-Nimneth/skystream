#!/usr/bin/env bash
# Failure-injection checks against the local Compose pipeline.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

TMP_DIR="$(mktemp -d)"
trap cleanup EXIT

compose build processor >/dev/null
compose --profile bench build loadgen >/dev/null

echo "# skystream chaos verification"
echo
echo "- Date: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
echo "- Host: $(hardware_line)"
echo

# ---------------------------------------------------------------- Scenario A
echo "Running scenario A: ClickHouse outage..." >&2
reset_pipeline

loadgen_log="$TMP_DIR/outage.log"
run_loadgen "$loadgen_log" \
  --rate 5000 \
  --duration 30s \
  --workers 4 \
  --drift-rate 0.01 \
  --corrupt-rate 0.005 \
  --seed 11 &
loadgen_pid=$!

sleep 5
compose stop clickhouse >/dev/null
sleep 15
compose start clickhouse >/dev/null
wait_clickhouse 120
wait_ready 120

if ! wait "$loadgen_pid"; then
  cat "$loadgen_log" >&2
  exit 1
fi
wait_lag 300

read -r valid drift corrupt seconds < <(parse_loadgen "$loadgen_log")
persisted=$(scalar "SELECT uniqExact(event_id) FROM skystream.telemetry_events")
read -r dlq broker_dlq duplicates < <(dlq_stats)
restarts=$(restart_count)

outage_result="PASS"
if ! reconciled "$persisted" "$((valid + drift))" "$corrupt" "$dlq" "$broker_dlq"; then
  outage_result="FAIL"
fi

echo "## Scenario A: ClickHouse outage"
echo
echo "- Outage duration: 15s at 5,000 events/sec"
echo "- Produced valid: $((valid + drift))"
echo "- Persisted unique: $persisted"
echo "- Produced corrupt: $corrupt"
echo "- DLQ unique in ClickHouse / Kafka: $dlq / $broker_dlq (extra ClickHouse rows: $duplicates)"
echo "- Final consumer lag: 0"
echo "- Processor restarts during recovery: $restarts"
echo "- Zero-loss reconciliation: **$outage_result**"
echo

# ---------------------------------------------------------------- Scenario B
echo "Running scenario B: poison pills and drift storm..." >&2
reset_pipeline
restart_before=$(restart_count)

python3 - "$TMP_DIR/inject.txt" <<'PY'
import sys

lines = []
lines += ['{"hex":"a1b2c3","lat":51,"lon":0,"alt_baro":1000,"gs":100,"mystery":1}'] * 50
lines += ['{"hex":"a1b2c3","lat":51,"lon":0,"alt_baro":1000,"gs":100,"seen":"many"}'] * 50
lines += ['{"hex":"a1b2c3","lat":null,"lon":0,"alt_baro":1000,"gs":100}'] * 300
lines += ['{"hex":"a1b2c3","lat":51,"lon":0,"alt_baro":1000,"gs":100}'] * 700
lines += ['{"hex":'] * 20
open(sys.argv[1], "w").write("\n".join(lines) + "\n")
PY

compose exec -T redpanda rpk topic produce "$TOPIC" --brokers "$BROKERS" -k chaos \
  <"$TMP_DIR/inject.txt" >/dev/null

wait_lag 60
ready_status=$(curl -fsS "$PROCESSOR_URL/readyz" 2>/dev/null || true)
restart_after=$(restart_count)

compose stop processor >/dev/null
read -r dlq_unique broker_dlq duplicates < <(dlq_stats)

persisted=$(scalar "SELECT uniqExact(event_id) FROM skystream.telemetry_events")
dlq_total=$(scalar "SELECT count() FROM skystream.dlq_events")
dlq_malformed=$(scalar "SELECT uniqExact(topic,kafka_partition,kafka_offset) FROM skystream.dlq_events WHERE error_category = 'malformed_json'")
drift_rows=$(scalar "SELECT count() FROM skystream.schema_drift_events")
drift_detail=$(ch "SELECT field_path, drift_kind, occurrence_count
  FROM skystream.schema_drift_events ORDER BY field_path, drift_kind FORMAT TSV")

storm_result="PASS"
if [ "$ready_status" != "ready" ] || [ "$restart_after" != "$restart_before" ] ||
  [ "$dlq_malformed" -ne 20 ] || [ "$persisted" -ne 1100 ] ||
  ! reconciled "$persisted" 1100 20 "$dlq_unique" "$broker_dlq" ||
  ! valid_drift "$drift_detail"; then
  storm_result="FAIL"
fi

echo "## Scenario B: poison pills and drift storm"
echo
echo "- Injected: 50 new-field, 50 type-mismatch, 1,000 null/valid messages, 20 malformed"
echo "- Processor ready before shutdown: ${ready_status:-no}"
echo "- Processor restarts: $((restart_after - restart_before))"
echo "- Persisted unique: $persisted (expected 1,100)"
echo "- DLQ rows: $dlq_total (unique malformed: $dlq_malformed, Kafka: $broker_dlq, expected 20)"
echo "- Drift alert rows: $drift_rows (expected 3 aggregated signatures)"
echo
echo '```'
printf '%s\n' "$drift_detail"
echo '```'
echo
echo "- No alert flooding and no processor crash: **$storm_result**"
echo

[[ "$outage_result" == PASS && "$storm_result" == PASS ]]
