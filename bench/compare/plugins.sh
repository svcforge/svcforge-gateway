#!/usr/bin/env bash
# Plugin chain scaling for svcforge: 0, 5, 10, 20 and 50 synthetic
# pass-through plugins (svcforge-pN), and the five real core plugins
# (recovery, access_log, rate_limit, api_key, metrics) for comparison. All
# variants run at once on the same cores; run.sh interleaves them.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
counts=${BENCH_PLUGIN_COUNTS:-0,5,10,20,50}
variants=""
IFS=, read -ra count_values <<< "$counts"
for n in "${count_values[@]}"; do variants+="svcforge-p$n,"; done

BENCH_OUTPUT=${BENCH_OUTPUT:-/tmp/svcforge-gateway-plugins-$(date +%Y%m%d-%H%M%S)} \
  BENCH_GATEWAYS="${variants}svcforge-core" BENCH_DIRECT=0 \
  BENCH_CORES=${BENCH_CORES:-4} BENCH_SWEEP_CORES=${BENCH_SWEEP_CORES:-4} \
  BENCH_CONNECTIONS=${BENCH_CONNECTIONS:-64,256} BENCH_SWEEP_CONNECTIONS=${BENCH_SWEEP_CONNECTIONS:-256} \
  exec bash "$here/run.sh"
