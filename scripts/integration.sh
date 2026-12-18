#!/usr/bin/env bash
# Exercise topic selection, group recovery and dashboard SQL in a disposable project.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
TMP_DIR=$(mktemp -d)
trap cleanup EXIT
compose build processor dashboard >&2
compose up -d --wait clickhouse redpanda
compose run --rm redpanda-init
rpk() { compose exec -T redpanda rpk "$@" --brokers "$BROKERS"; }
rpk topic create test.raw -p 2 -r 1
sed 's/skystream/testdb/g' "$ROOT/deploy/clickhouse/init.sql" | compose exec -T clickhouse clickhouse-client --multiquery
export SKYSTREAM_CLICKHOUSE_DATABASE=testdb SKYSTREAM_KAFKA_RAW_TOPIC=test.raw
printf '%s\n' '{"hex":"999999"}' | rpk topic produce telemetry.raw -k wrong
printf '%s\n' '{"hex":"abc123","alt_baro":"ground"}' '{"hex":"abc123","alt_baro":"ground"}' '{"hex":"def456","alt_baro":1200}' '{"hex":"dddddd"}' '{"hex":' | rpk topic produce test.raw -k sample
compose up -d --no-build processor dashboard
wait_for_count() {
  local start=$SECONDS
  until [[ "$(scalar "$1")" == "$2" ]]; do
    if (( SECONDS-start >= 60 )); then compose logs processor dashboard; return 1; fi
    sleep 1
  done
}
wait_for_count 'SELECT count() FROM testdb.telemetry_events' 4
wait_lag 60
rpk group describe "$GROUP" >"$TMP_DIR/group"
grep -q 'test.raw' "$TMP_DIR/group"
if grep -q 'telemetry.raw' "$TMP_DIR/group"; then exit 1; fi
[[ $(scalar 'SELECT count() FROM skystream.telemetry_events') == 0 ]]
url="http://$(compose port dashboard 8080)"
curl -fsS "$url/api/flights/stats" | python3 -c 'import json,sys; d=json.load(sys.stdin); assert [d[k] for k in ("active_aircraft","on_ground","airborne","unknown")]==[3,1,1,1],d'
curl -fsS "$url/api/summary" | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["lag_available"] and d["total_lag"]==0,d'
compose restart processor
printf '%s\n' '{"hex":"aaaaaa"}' | rpk topic produce test.raw -k sample
wait_for_count 'SELECT count() FROM testdb.telemetry_events' 5
wait_lag 60
# Replay under a new group and force a merge to verify replacement keys.
replay_id=$(compose run --rm -d --no-deps -e SKYSTREAM_KAFKA_RAW_TOPIC=telemetry.raw processor --topic=test.raw --group=replay)
wait_for_count "SELECT count() FROM testdb.dlq_events WHERE consumer_group='replay'" 1
GROUP=replay wait_lag 60
docker stop "$replay_id" >/dev/null
ch 'OPTIMIZE TABLE testdb.telemetry_events FINAL'
[[ $(scalar 'SELECT count() FROM testdb.telemetry_events FINAL') == 5 ]]
# Join the original group, then force an ownership transfer.
compose run --rm -d --no-deps processor --group="$GROUP" --dedup-window=1s
start=$SECONDS
until rpk group describe "$GROUP" | grep -Eq '^MEMBERS +2$'; do
  if (( SECONDS-start > 45 )); then exit 1; fi
  sleep 1
done
compose stop processor
# A late ground report must not override a newer takeoff.
now=$(date +%s)
printf '%s\n' "{\"hex\":\"abc123\",\"now\":$((now+1)),\"alt_baro\":900,\"extra\":1}"   "{\"hex\":\"abc123\",\"now\":$((now-5)),\"alt_baro\":\"ground\"}" | rpk topic produce test.raw -k sample
wait_for_count 'SELECT count() FROM testdb.telemetry_events FINAL' 7
wait_lag 60
wait_for_count "SELECT count() FROM testdb.schema_drift_events WHERE field_path='extra'" 1
curl -fsS "$url/api/flights/stats" | python3 -c 'import json,sys; d=json.load(sys.stdin); assert [d[k] for k in ("active_aircraft","on_ground","airborne","unknown")]==[4,0,2,2],d'
echo 'Integration passed'
