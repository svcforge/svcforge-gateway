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

output=${BENCH_OUTPUT:-/tmp/svcforge-gateway-compare-$(date +%Y%m%d-%H%M%S)}
gateways=${BENCH_GATEWAYS:-svcforge,nginx,envoy,traefik,apisix}
direct=${BENCH_DIRECT:-1}
connections=${BENCH_CONNECTIONS:-1,16,64,128,256,512,1024}
cores_list=${BENCH_CORES:-1,2,4,8}
sweep_cores=${BENCH_SWEEP_CORES:-4}
sweep_connections=${BENCH_SWEEP_CONNECTIONS:-256}
duration=${BENCH_DURATION:-10s}
warmup=${BENCH_WARMUP:-3s}
runs=${BENCH_RUNS:-3}
path=${BENCH_PATH:-health}
method=${BENCH_METHOD:-GET}
backend_cpuset=${BENCH_BACKEND_CPUSET:-8-9}
backend_procs=${BENCH_BACKEND_GOMAXPROCS:-2}
client_cpuset=${BENCH_CLIENT_CPUSET:-10-11}
client_threads=${BENCH_CLIENT_THREADS:-2}

for command in go docker python3; do
  command -v "$command" > /dev/null || { echo "missing command: $command" >&2; exit 1; }
done
vm_cpus=$(docker info --format '{{.NCPU}}')
for setting in gateways cores_list connections; do
  [[ -n ${!setting} ]] || { echo "empty $setting" >&2; exit 1; }
done
IFS=, read -ra core_values <<< "$cores_list"
IFS=, read -ra connection_values <<< "$connections"
IFS=, read -ra gateway_values <<< "$gateways"
max_cores=$sweep_cores
for c in "${core_values[@]}"; do if ((c > max_cores)); then max_cores=$c; fi; done
if ((max_cores > ${backend_cpuset%%[-,]*} || max_cores > ${client_cpuset%%[-,]*})); then
  echo "gateway CPUs 0-$((max_cores - 1)) overlap backend ($backend_cpuset) or client ($client_cpuset) CPUs" >&2
  exit 1
fi
for set in "$backend_cpuset" "$client_cpuset"; do
  if (($(cpuset_max "$set") >= vm_cpus)); then
    echo "CPU set $set is outside the Docker VM's $vm_cpus CPUs" >&2
    exit 1
  fi
done
for name in "${gateway_values[@]}"; do gateway_image "$name" > /dev/null; done

mkdir -p "$output/raw"
workdir=$(mktemp -d)
bindir="$workdir/bin"
cleanup() { remove_containers; rm -rf "$workdir"; }
trap cleanup EXIT
remove_containers
docker network inspect "$network" > /dev/null 2>&1 || docker network create "$network" > /dev/null

arch=$(docker version --format '{{.Server.Arch}}')
(cd "$root" && GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -o "$bindir/gateway" ./bench/svcforgegw \
  && GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -o "$bindir/http-backend" ./bench/httpbackend)

cat > "$output/environment.txt" <<EOF
date=$(date -u +%Y-%m-%dT%H:%M:%SZ)
revision=$(git -C "$root" rev-parse HEAD)
dirty=$(test -n "$(git -C "$root" status --porcelain)" && echo yes || echo no)
go=$(go version)
host=$(uname -sm) $(sysctl -n machdep.cpu.brand_string 2>/dev/null || true)
docker=$(docker version --format '{{.Server.Version}}') context=$(docker context show) vm_cpus=$vm_cpus
images=$(for n in "${gateway_values[@]}"; do printf '%s ' "$(gateway_image "$n")"; done)
method=$method path=/api/http/$path
connections=$connections cores=$cores_list sweep_cores=$sweep_cores sweep_connections=$sweep_connections
warmup=$warmup duration=$duration runs=$runs
gateway_cpuset=0-(N-1) backend_cpuset=$backend_cpuset backend_gomaxprocs=$backend_procs
client_cpuset=$client_cpuset client_threads=$client_threads
EOF

start_backend
start_client
wait_ready "$(target_url direct)" "$backend"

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

# All gateways run at once on the same CPUs, idle except the one under load,
# so runs can be interleaved without restarting containers.
core_set=$(printf '%s\n' "${core_values[@]}" "$sweep_cores" | sort -nu)
for cores in $core_set; do
  point_connections=$(connections_for "$cores")
  [[ -z $point_connections ]] && continue
  for name in "${gateway_values[@]}"; do start_gateway "$name" "$cores"; done
  for name in "${gateway_values[@]}"; do wait_ready "$(target_url "$name")" "sfb-gw-$name"; done
  for conn in $point_connections; do run_point "$cores" "$conn"; done
  for name in "${gateway_values[@]}"; do
    docker logs "sfb-gw-$name" > "$output/raw/$name-n$cores.log" 2>&1 || true
    docker rm -f "sfb-gw-$name" > /dev/null
  done
done

python3 "$here/report.py" "$output" "$sweep_cores" "$sweep_connections"
echo "raw results: $output"
