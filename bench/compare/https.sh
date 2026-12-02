#!/usr/bin/env bash
# Upstream HTTPS: the same load through every gateway with plain HTTP and
# with TLS between gateway and backend, to show what upstream TLS costs.
# Each gateway verifies the backend certificate (a private CA for
# sfb-backend) and keeps upstream connections open, so the cost is mostly
# record encryption, not handshakes. Clients still talk plain HTTP/1.1 to
# the gateway.
#
#   15-byte responses at BENCH_CONNECTIONS (default 64,256,1024)
#   BENCH_HTTPS_PAYLOAD-byte responses (default 65536; empty skips) at 64
#
# Both protocols run in this script, one after the other, with run.sh's
# settings otherwise (4 gateway cores, three 10-second runs per point).
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
output=${BENCH_OUTPUT:-/tmp/svcforge-gateway-https-$(date +%Y%m%d-%H%M%S)}
cores=${BENCH_SWEEP_CORES:-4}
connections=${BENCH_CONNECTIONS:-64,256,1024}
payload=${BENCH_HTTPS_PAYLOAD-65536}
mkdir -p "$output"

# point LABEL PATH CONNECTIONS SWEEP_CONNECTIONS: run.sh over http, then https.
point() {
  local upstream
  for upstream in http https; do
    echo "== $upstream $2 at $3 connections"
    BENCH_OUTPUT="$output/$upstream-$1" BENCH_UPSTREAM=$upstream BENCH_PATH=$2 \
      BENCH_CORES="$cores" BENCH_SWEEP_CORES="$cores" BENCH_CONNECTIONS="$3" \
      BENCH_SWEEP_CONNECTIONS="$4" bash "$here/run.sh" > "$output/$upstream-$1.log" 2>&1
  done
}

point health health "$connections" "${connections%%,*}"
if [[ -n $payload ]]; then
  point "bytes-$payload" "bytes/$payload" 64 64
fi
python3 "$here/https_report.py" "$output"
echo "raw results: $output"
