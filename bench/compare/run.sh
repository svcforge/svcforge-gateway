#!/usr/bin/env bash
# Compare svcforge with nginx, Envoy, Traefik and APISIX in Docker: a
# concurrency sweep at fixed cores, a CPU sweep at fixed connections, tail
# latency, RPS per core and (svcforge) allocations per request.
#
# Every process runs in a container on one bridge network, pinned with
# --cpuset-cpus: gateway on CPUs 0..N-1, backend and wrk on their own CPUs,
# so the numbers include the VM's virtual network but nothing else differs.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
# shellcheck source=lib.sh
source "$here/lib.sh"

# shellcheck source=common.sh
source "$here/common.sh"

direct=${BENCH_DIRECT:-1}
connections=${BENCH_CONNECTIONS:-1,16,64,128,256,512,1024}
cores_list=${BENCH_CORES:-1,2,4,8}
sweep_cores=${BENCH_SWEEP_CORES:-4}
sweep_connections=${BENCH_SWEEP_CONNECTIONS:-256}
duration=${BENCH_DURATION:-10s}
warmup=${BENCH_WARMUP:-3s}
runs=${BENCH_RUNS:-3}
body_bytes=${BENCH_BODY_BYTES:-0}

for setting in cores_list connections; do
  [[ -n ${!setting} ]] || { echo "empty $setting" >&2; exit 1; }
done
IFS=, read -ra core_values <<< "$cores_list"
IFS=, read -ra connection_values <<< "$connections"
max_cores=$sweep_cores
for c in "${core_values[@]}"; do if ((c > max_cores)); then max_cores=$c; fi; done

bench_prepare "$max_cores" "method=$method path=/api/$upstream/$path body_bytes=$body_bytes
connections=$connections cores=$cores_list sweep_cores=$sweep_cores sweep_connections=$sweep_connections
warmup=$warmup duration=$duration runs=$runs"

# connections_for CORES: the connection counts measured at CORES cores.
connections_for() {
  local list=()
  if (($1 == sweep_cores)); then list=("${connection_values[@]}"); fi
  for c in "${core_values[@]}"; do
    if ((c == $1)) && [[ " ${list[*]-} " != *" $sweep_connections "* ]]; then list+=("$sweep_connections"); fi
  done
  echo "${list[@]-}"
}

# point_names CORES CONNECTIONS: the gateways measured at one point; the
# no-gateway baseline joins the concurrency sweep.
point_names() {
  local names=("${gateway_values[@]}")
  if [[ $direct == 1 ]] && (($1 == sweep_cores)) && [[ ",$connections," == *",$2,"* ]]; then
    names=(direct "${names[@]}")
  fi
  echo "${names[@]}"
}

# run_point CORES CONNECTIONS: warm up every gateway, then measure them
# round-robin, rotating the order each run so no gateway always runs first
# or last while the host heats up or the VM's vCPUs move between cores.
run_point() {
  local names name run i n file
  read -ra names <<< "$(point_names "$1" "$2")"
  n=${#names[@]}
  for name in "${names[@]}"; do measure "$name" "$(core_label "$name" "$1")" "$2" "$warmup" "$(point_file "$name" "$1" "$2" warm)"; done
  for ((run = 1; run <= runs; run++)); do
    for ((i = 0; i < n; i++)); do
      name=${names[$(((i + run - 1) % n))]}
      file=$(point_file "$name" "$1" "$2" "r$run")
      measure "$name" "$(core_label "$name" "$1")" "$2" "$duration" "$file"
      echo "$name cores=$1 connections=$2 run=$run: $(sed -nE 's/^BENCH .*"requests":([0-9]+).*/\1 requests/p' "$file")"
    done
  done
}
core_label() { if [[ $1 == direct ]]; then echo 0; else echo "$2"; fi; }
point_file() { echo "$output/raw/$1-n$(core_label "$1" "$2")-c$3-$4.txt"; }

core_set=$(printf '%s\n' "${core_values[@]}" "$sweep_cores" | sort -nu)
for cores in $core_set; do
  point_connections=$(connections_for "$cores")
  [[ -z $point_connections ]] && continue
  start_gateways "$cores"
  for conn in $point_connections; do run_point "$cores" "$conn"; done
  stop_gateways "n$cores"
done

python3 "$here/report.py" "$output" "$sweep_cores" "$sweep_connections"
echo "raw results: $output"
