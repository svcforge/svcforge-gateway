#!/usr/bin/env bash
# Soak test: hold each gateway under steady load for BENCH_SOAK (default 30m)
# and record how it changes over time. Gateways run one at a time on the
# same cores. wrk runs in back-to-back 60-second chunks so throughput and
# latency form a time series (so client connections are reopened every
# minute). Every 10 seconds a sampler on the client's CPUs reads the
# container's memory, process/thread count and open file descriptors from
# its cgroup; once a minute it also reads svcforge's goroutines and heap
# (which briefly pauses the Go runtime). Run once with BENCH_SOAK=30m and
# once with 2h (or 24h on a dedicated machine).
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
# shellcheck source=lib.sh
source "$here/lib.sh"
# shellcheck source=common.sh
source "$here/common.sh"

cores=${BENCH_SWEEP_CORES:-4}
connections=${BENCH_CONNECTIONS:-256}
soak=${BENCH_SOAK:-30m}
chunk=${BENCH_CHUNK_SECONDS:-60}
interval=${BENCH_SAMPLE_SECONDS:-10}

seconds() {
  case $1 in
    *h) echo $((${1%h} * 3600)) ;;
    *m) echo $((${1%m} * 60)) ;;
    *s) echo "${1%s}" ;;
    *) echo "$1" ;;
  esac
}
total=$(seconds "$soak")
bench_prepare "$cores" "cores=$cores connections=$connections soak=$soak chunk=${chunk}s sample_interval=${interval}s path=/api/http/$path"

# sample NAME OUT: one CSV row per interval until killed.
sample() {
  local container="sfb-gw-$1" start now vars goroutines heap n=0
  start=$(date +%s)
  echo "t,mem_bytes,pids,fds,cpu_usec,goroutines,heap_bytes" > "$2"
  while true; do
    now=$(($(date +%s) - start))
    goroutines="" heap=""
    if [[ $1 == svcforge* ]] && ((n++ % (60 / interval > 0 ? 60 / interval : 1) == 0)); then
      goroutines=$(docker exec "$client" curl -fsS "http://$container:6060/debug/pprof/goroutine?debug=1" 2>/dev/null \
        | sed -nE '1s/^goroutine profile: total ([0-9]+).*/\1/p') || true
      vars=$(svcforge_vars "$1" 2>/dev/null) || vars=""
      heap=$(sed -nE 's/.*"HeapInuse": *([0-9]+).*/\1/p' <<< "$vars") || true
    fi
    echo "$now,$(memory_bytes "$container" memory.current),$(process_count "$container"),$(fd_count "$container"),$(
      cpu_usec "$container"),$goroutines,$heap" >> "$2"
    sleep "$interval"
  done
}

for name in "${gateway_values[@]}"; do
  start_gateway "$name" "$cores"
  wait_ready "$(target_url "$name")" "sfb-gw-$name"
  sample "$name" "$output/raw/$name-samples.csv" &
  sampler=$!
  started=$(date +%s)
  : > "$output/raw/$name-chunks.jsonl"
  while (($(date +%s) - started < total)); do
    left=$((total - ($(date +%s) - started)))
    t=$(($(date +%s) - started))
    # A failed chunk is logged and skipped rather than ending the soak.
    { wrk_run "$name" "$connections" "$((left < chunk ? left : chunk))s" "" || echo "chunk at ${t}s failed" >&2; } \
      | sed -nE "s/^BENCH \{(.*)\}$/{\"t\":$t,\1}/p" >> "$output/raw/$name-chunks.jsonl"
  done
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  docker logs "sfb-gw-$name" > "$output/raw/$name-soak.log" 2>&1 || true
  docker rm -f "sfb-gw-$name" > /dev/null
  echo "$name soak $soak complete"
done

python3 "$here/soak_report.py" "$output"
echo "raw results: $output"
