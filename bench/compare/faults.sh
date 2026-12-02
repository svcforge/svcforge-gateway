#!/usr/bin/env bash
# Failure scenarios for every gateway, all on the same cores. The
# /api/fault/ route has a 1s upstream timeout on every gateway; /api/down/
# points at a port nothing listens on.
#
#   timeout       upstream answers after 3s           -> expect a timeout error after ~1s
#   drop          upstream closes without a response  -> expect a 5xx, not a hang
#   truncate      upstream sends 7 of 1000 body bytes -> expect a 5xx, not a 200
#   down          nothing listens on the upstream port
#   recovery      normal traffic right after the faults: expect no errors
#   hol           fast requests while slow (200ms) requests share the route,
#                 against the same fast load alone (head-of-line blocking)
#   backpressure  every request takes 50ms upstream, at 1024 connections:
#                 throughput against the 20,480 RPS a gateway that forwards
#                 all requests concurrently would reach, latency, memory
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
# shellcheck source=lib.sh
source "$here/lib.sh"
# shellcheck source=common.sh
source "$here/common.sh"

cores=${BENCH_SWEEP_CORES:-4}
duration=${BENCH_DURATION:-10s}
bench_prepare "$cores" "cores=$cores duration=$duration fault_timeout=1s"
start_gateways "$cores"

# fault NAME SCENARIO CONNECTIONS DURATION ROUTE: one measured run with
# per-status counts.
fault() {
  count_status=1 measure "$1" "$cores" "$3" "$4" "$output/raw/$1-$2.txt" "$5"
  echo "$1 $2: $(sed -nE 's/^BENCH .*"statuses":(\{[^}]*\}).*/\1/p' "$output/raw/$1-$2.txt")"
}

# sample_memory CONTAINER PID OUT: memory.current every 0.5s while PID runs.
sample_memory() {
  while kill -0 "$2" 2>/dev/null; do
    memory_bytes "$1" memory.current >> "$3"
    sleep 0.5
  done
}

for name in "${gateway_values[@]}"; do
  fault "$name" timeout 16 "$duration" fault/sleep/3000
  fault "$name" drop 16 "$duration" fault/drop
  fault "$name" truncate 16 "$duration" fault/truncate
  fault "$name" down 16 "$duration" down/x
  fault "$name" recovery 64 5s http/health

  measure "$name" "$cores" 64 "$duration" "$output/raw/$name-hol-alone.txt" http/health
  # The slow load starts first and outlasts the measured window by 5s
  # (measure's CPU reads add a little before wrk starts).
  wrk_run "$name" 32 "$(( ${duration%s} + 6 ))s" http/sleep/200 > "$output/raw/$name-hol-slow.txt" &
  slow=$!
  sleep 1
  measure "$name" "$cores" 64 "$duration" "$output/raw/$name-hol-mixed.txt" http/health
  wait "$slow"
  echo "$name hol: done"

  count_status=1 wrk_run "$name" 1024 20s http/sleep/50 > "$output/raw/$name-backpressure.txt" &
  load=$!
  sample_memory "sfb-gw-$name" "$load" "$output/raw/$name-backpressure.mem"
  wait "$load"
  echo "$name backpressure: $(sed -nE 's/^BENCH .*"statuses":(\{[^}]*\}).*/\1/p' "$output/raw/$name-backpressure.txt")"
done
stop_gateways faults

python3 "$here/fault_report.py" "$output"
echo "raw results: $output"
