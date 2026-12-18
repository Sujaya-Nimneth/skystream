#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
reconciled 10 10 2 2 2
# A duplicate cannot compensate for one missing coordinate.
if reconciled 9 10 2 2 2 || reconciled 10 10 2 1 2 || reconciled 10 10 2 2 1; then exit 1; fi
valid_drift $'lat\tnull_spike\t1\nmystery\tnew_field\t50\nseen\ttype_mismatch\t50'
if valid_drift $'lat\tnull_spike\t4'; then exit 1; fi
if wait_lag 0 2>/dev/null; then exit 1; fi

# A zero count in the fast bucket is valid. Missing observations must fail.
METRICS_URL=fixture
curl() {
  printf '%s\n' 'skystream_e2e_latency_ms_bucket{le="10"} 0' \
    'skystream_e2e_latency_ms_sum 2.5e+01' 'skystream_e2e_latency_ms_count 2'
}
[[ "$(ack_stats 2)" == "12.50 0.0" ]]
if ack_stats 3 2>/dev/null; then exit 1; fi
