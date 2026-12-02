#!/usr/bin/env bash
# Run every P1 scenario one after another (never concurrently, so they do
# not disturb each other): payloads, faults, upstream HTTPS, plugins,
# streams, then soak
# runs for each duration in BENCH_SOAKS (default "30m 2h"). Results go to
# one directory per scenario under BENCH_OUTPUT.
set -uo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
output=${BENCH_OUTPUT:-/tmp/svcforge-gateway-p1-$(date +%Y%m%d-%H%M%S)}
soaks=${BENCH_SOAKS:-30m 2h}
mkdir -p "$output"
status=0

run() {
  local name=$1
  shift
  echo "$(date -u +%H:%M:%S) start $name"
  if BENCH_OUTPUT="$output/$name" "$@" > "$output/$name.log" 2>&1; then
    echo "$(date -u +%H:%M:%S) done  $name"
  else
    echo "$(date -u +%H:%M:%S) FAILED $name (see $output/$name.log)"
    status=1
  fi
}

run payload bash "$here/payload.sh"
run faults bash "$here/faults.sh"
run https bash "$here/https.sh"
run plugins bash "$here/plugins.sh"
run streams bash "$here/stream.sh"
for soak in $soaks; do
  run "soak-$soak" env BENCH_SOAK="$soak" bash "$here/soak.sh"
done
echo "results: $output"
exit $status
