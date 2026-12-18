#!/usr/bin/env bash
# Shared helpers for benchmark and chaos scripts.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BASE_COMPOSE="$ROOT/docker-compose.yml"
BENCH_OVERRIDE="$ROOT/scripts/bench.override.yml"
export SKYSTREAM_CLICKHOUSE_DATABASE=skystream SKYSTREAM_KAFKA_RAW_TOPIC=telemetry.raw
GROUP=skystream-bench
BROKERS=redpanda:9092
TOPIC=telemetry.raw
PROJECT="skystream-test-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')"

compose() { docker compose -p "$PROJECT" -f "$BASE_COMPOSE" -f "$BENCH_OVERRIDE" "$@"; }


ch() { compose exec -T clickhouse clickhouse-client --query "$1"; }

scalar() { ch "$1" | tr -d '[:space:]'; }

wait_clickhouse() {
  local timeout="${1:-120}" start=$SECONDS
  until compose exec -T clickhouse clickhouse-client --query "SELECT 1" >/dev/null 2>&1; do
    if (( SECONDS - start > timeout )); then
      echo "clickhouse not ready" >&2
      return 1
    fi
    sleep 1
  done
}

wait_ready() {
  local timeout="${1:-90}" start=$SECONDS
  until PROCESSOR_URL="http://$(compose port processor 8080 2>/dev/null)" && curl --max-time 3 -fsS "$PROCESSOR_URL/readyz" >/dev/null 2>&1; do
    if (( SECONDS - start > timeout )); then
      echo "processor not ready" >&2
      return 1
    fi
    sleep 1
  done
}

wait_lag() {
  local timeout="${1:-300}" start=$SECONDS lag=""
  while (( SECONDS - start < timeout )); do
    lag=$(compose exec -T redpanda rpk group describe "$GROUP" --brokers "$BROKERS" 2>/dev/null |
      awk -v topic="$SKYSTREAM_KAFKA_RAW_TOPIC" '/TOTAL-LAG/{lag=$2} $1==topic && $3 ~ /^[0-9]+$/ {committed=1} END {if (committed) print lag}' || true)
    if [ "$lag" = "0" ]; then
      return 0
    fi
    sleep 1
  done
  echo "consumer lag did not drain (last=${lag:-unknown})" >&2
  return 1
}

cleanup() {
  if [ -n "${sampler:-}" ]; then kill "$sampler" 2>/dev/null || true; fi
  compose --profile bench down -v --remove-orphans --rmi local >&2
  rm -rf "$TMP_DIR"
}

reset_pipeline() {
  compose down -v >&2
  compose up -d --no-build processor >&2
  wait_ready 120
  METRICS_URL="$PROCESSOR_URL/metrics"
}

restart_count() {
  docker inspect -f '{{.RestartCount}}' "$(compose ps -q processor)"
}

# Replays may add rows to either DLQ. Count each input coordinate once.
dlq_stats() {
  local rows unique kafka
  rows=$(scalar "SELECT count() FROM skystream.dlq_events")
  unique=$(scalar "SELECT uniqExact(topic,kafka_partition,kafka_offset) FROM skystream.dlq_events")
  kafka=$(compose exec -T redpanda timeout 30 rpk topic consume telemetry.dlq -o :end -f '%v\n' --brokers "$BROKERS" |
    python3 -c 'import json,sys; print(len({(r["topic"],r["partition"],r["offset"]) for r in map(json.loads,sys.stdin)}))') || return 1
  echo "$unique $kafka $((rows-unique))"
}

reconciled() {
  [ "$1" -eq "$2" ] && [ "$3" -eq "$4" ] && [ "$3" -eq "$5" ]
}

valid_drift() {
  [[ "$1" == $'lat\tnull_spike\t1\nmystery\tnew_field\t50\nseen\ttype_mismatch\t50' ]]
}

run_loadgen() {
  local log="$1"
  shift
  compose --profile bench run --rm --no-deps loadgen "$@" >"$log" 2>&1
}

parse_loadgen() {
  python3 - "$1" <<'PY'
import datetime
import json
import sys

start = stop = None
counts = {}
for raw in open(sys.argv[1], errors="replace"):
    raw = raw.strip()
    idx = raw.find("{")
    if idx < 0:
        continue
    try:
        doc = json.loads(raw[idx:])
    except Exception:
        continue
    if doc.get("msg") == "loadgen started":
        start = doc.get("time")
    elif doc.get("msg") == "loadgen stopped":
        stop = doc.get("time")
        counts = doc

if not start or not stop:
    raise SystemExit("loadgen log missing start/stop lines")


def parse(value):
    return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))


duration = (parse(stop) - parse(start)).total_seconds()
print(counts.get("valid", 0), counts.get("drift", 0), counts.get("corrupt", 0), f"{duration:.3f}")
PY
}

start_sampler() {
  local out="$1"
  (
    while :; do
      ts=$(python3 -c 'import time; print(time.time_ns())')
      body=$(curl -fsS "$METRICS_URL" 2>/dev/null || true)
      rss=$(printf '%s\n' "$body" | awk '/^process_resident_memory_bytes /{print $2; exit}')
      cpu=$(printf '%s\n' "$body" | awk '/^process_cpu_seconds_total /{print $2; exit}')
      if [ -n "${rss:-}" ] && [ -n "${cpu:-}" ]; then
        printf '%s %s %s\n' "$ts" "$rss" "$cpu" >>"$out"
      fi
      sleep 1
    done
  ) &
}

summarize_metrics() {
  python3 - "$1" <<'PY'
import sys

rows = []
for line in open(sys.argv[1]):
    parts = line.split()
    if len(parts) != 3:
        continue
    try:
        rows.append((int(parts[0]), float(parts[1]), float(parts[2])))
    except ValueError:
        continue
if not rows:
    print("0 0")
    raise SystemExit

peak_rss_mb = max(row[1] for row in rows) / 1024 / 1024
cpu_percent = 0.0
if len(rows) > 1:
    elapsed = (rows[-1][0] - rows[0][0]) / 1e9
    if elapsed > 0:
        cpu_percent = max(0.0, (rows[-1][2] - rows[0][2]) / elapsed * 100)
print(f"{peak_rss_mb:.1f} {cpu_percent:.1f}")
PY
}

# Use the full-run histogram, not the rolling tracker. A processor restart
# resets counters, so reject incomplete measurements.
ack_stats() {
  curl -fsS --max-time 5 "$METRICS_URL" | awk -v expected="$1" '
    $1 == "skystream_e2e_latency_ms_count" { n=$2 }
    $1 == "skystream_e2e_latency_ms_sum" { total=$2 }
    $1 == "skystream_e2e_latency_ms_bucket{le=\"10\"}" { fast=$2 }
    END {
      if (!n || n != expected || total == "" || fast == "") {
        print "Acknowledgement histogram incomplete" > "/dev/stderr"
        exit 1
      }
      printf "%.2f %.1f\n", total/n, 100*fast/n
    }'
}

latency_stats() {
  ch "SELECT quantileExact(0.5)(e2e_latency_ms),
             quantileExact(0.95)(e2e_latency_ms),
             quantileExact(0.99)(e2e_latency_ms),
             max(e2e_latency_ms)
      FROM skystream.telemetry_events" | tr '\t' ' '
}

storage_stats() {
  ch "OPTIMIZE TABLE skystream.telemetry_events FINAL" >/dev/null
  local compressed raw
  compressed=$(scalar "SELECT sum(bytes_on_disk) FROM system.parts
    WHERE database = 'skystream' AND table = 'telemetry_events' AND active")
  raw=$(scalar "SELECT sum(length(raw_json)) FROM skystream.telemetry_events")
  echo "$compressed $raw"
}

hardware_line() {
  local cpu cores os docker
  cpu=$(sysctl -n machdep.cpu.brand_string 2>/dev/null ||
    awk -F: '/model name/{gsub(/^ +/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null ||
    echo unknown)
  cores=$(sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo unknown)
  os=$(uname -srm)
  docker=$(docker version --format '{{.Server.Version}}' 2>/dev/null || echo unknown)
  printf '%s, %s cores, %s, Docker %s' "$cpu" "$cores" "$os" "$docker"
}
