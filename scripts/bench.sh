#!/usr/bin/env bash
# Sustained-load benchmark against the local Compose pipeline.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DURATION="${BENCH_DURATION:-30}"
RATES="${BENCH_RATES:-5000 20000}"
WORKERS="${BENCH_WORKERS:-4}"
SEED="${BENCH_SEED:-42}"
DRIFT="${BENCH_DRIFT_RATE:-0.01}"
CORRUPT="${BENCH_CORRUPT_RATE:-0.005}"

TMP_DIR="$(mktemp -d)"
RESULTS="$TMP_DIR/results.tsv"
trap cleanup EXIT

compose build processor >/dev/null
compose --profile bench build loadgen >/dev/null

echo "# skystream benchmark"
echo
echo "- Date: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
echo "- Host: $(hardware_line)"
echo "- Load: ${DRIFT} schema drift, ${CORRUPT} malformed, ${DURATION}s per tier, ${WORKERS} workers, seed ${SEED}"
echo "- Path: loadgen -> Redpanda (6 partitions) -> processor -> ClickHouse"
echo "- Note: ingestor and dashboard are excluded so counts reflect only the generator."
echo

for rate in $RATES; do
  echo "Running tier ${rate} events/sec..." >&2
  reset_pipeline

  metrics_file="$TMP_DIR/metrics-${rate}.txt"
  loadgen_log="$TMP_DIR/loadgen-${rate}.log"
  start_sampler "$metrics_file"
  sampler=$!

  start_ns=$(python3 -c 'import time;print(time.monotonic_ns())')
  if ! run_loadgen "$loadgen_log" \
    --rate "$rate" \
    --duration "${DURATION}s" \
    --workers "$WORKERS" \
    --drift-rate "$DRIFT" \
    --corrupt-rate "$CORRUPT" \
    --seed "$SEED"; then
    cat "$loadgen_log" >&2
    exit 1
  fi

  wait_lag 300
  elapsed=$(python3 -c "import time;print((time.monotonic_ns()-$start_ns)/1e9)")
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true

  sampler=
  read -r valid drift corrupt seconds < <(parse_loadgen "$loadgen_log")
  persisted=$(scalar "SELECT uniqExact(event_id) FROM skystream.telemetry_events")
  read -r ack_mean ack_fast < <(ack_stats "$persisted")
  echo "- $rate eps ingest to ClickHouse acknowledgement: mean ${ack_mean} ms, ${ack_fast}% within 10 ms"
  read -r dlq broker_dlq duplicates < <(dlq_stats)
  echo "- $rate eps DLQ unique in ClickHouse / Kafka: $dlq / $broker_dlq (extra ClickHouse rows: $duplicates)"
  read -r p50 p95 p99 max_ms < <(latency_stats)
  read -r rss_mb cpu_pct < <(summarize_metrics "$metrics_file")
  read -r compressed raw < <(storage_stats)

  reconciliation="PASS"
  if ! reconciled "$persisted" "$((valid + drift))" "$corrupt" "$dlq" "$broker_dlq"; then
    reconciliation="FAIL"
  fi

  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$rate" "$valid" "$drift" "$corrupt" "$seconds" "$persisted" "$dlq" \
    "$p50" "$p95" "$p99" "$max_ms" "$rss_mb" "$cpu_pct" "$compressed" "$raw" \
    "$elapsed" "$reconciliation" >>"$RESULTS"
done

echo
python3 - "$RESULTS" <<'PY'
import sys

rows = [line.rstrip("\n").split("\t") for line in open(sys.argv[1]) if line.strip()]
columns = [
    "Tier (eps)", "Produced eps", "Through drain eps", "Pre-send p50 (ms)", "p95 (ms)",
    "p99 (ms)", "max (ms)", "Peak RSS (MB)", "CPU (% core)",
    "CH on-disk (MB)", "Raw JSON (MB)", "Ratio", "Reconciliation",
]
print("| " + " | ".join(columns) + " |")
print("|" + "|".join(["---:"] * len(columns)) + "|")

for row in rows:
    (rate, valid, drift, corrupt, seconds, persisted, dlq, p50, p95, p99,
     max_ms, rss_mb, cpu_pct, compressed, raw, elapsed, reconciliation) = row
    total = int(valid) + int(drift) + int(corrupt)
    produced_eps = total / float(seconds)
    persisted_eps = int(persisted) / float(elapsed)
    compressed_mb = int(compressed) / 1024 / 1024
    raw_mb = int(raw) / 1024 / 1024
    ratio = int(raw) / int(compressed) if int(compressed) else 0
    print(
        f"| {int(rate):,} | {produced_eps:,.0f} | {persisted_eps:,.0f} | "
        f"{float(p50):,.1f} | {float(p95):,.1f} | {float(p99):,.1f} | {float(max_ms):,.1f} | "
        f"{float(rss_mb):,.1f} | {float(cpu_pct):,.1f} | {compressed_mb:,.1f} | {raw_mb:,.1f} | "
        f"{ratio:.2f}x | {reconciliation} |"
    )

print()
print("Compression ratio compares raw JSON payload bytes to total on-disk bytes for")
print("`telemetry_events` after `OPTIMIZE ... FINAL`; the on-disk figure includes all")
print("columns and index files. CPU is the process CPU time delta over the run as a")
print("percentage of one core.")
print()
print("Reconciliation:")
for row in rows:
    (rate, valid, drift, corrupt, seconds, persisted, dlq, _p50, _p95, _p99,
     _max, _rss, _cpu, _comp, _raw, _elapsed, reconciliation) = row
    print(
        f"- {int(rate):,} eps: produced valid {int(valid) + int(drift):,}, "
        f"persisted {int(persisted):,}; produced corrupt {int(corrupt):,}, "
        f"DLQ {int(dlq):,} — **{reconciliation}**"
    )
PY

if grep -q $'\tFAIL$' "$RESULTS"; then exit 1; fi
