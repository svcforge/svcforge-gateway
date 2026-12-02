#!/usr/bin/env bash
# Setup shared by the bench/compare scripts: settings every script accepts,
# validation, cross-compiling the Go binaries, recording the environment,
# and starting the backend and client containers. Source after lib.sh.

output=${BENCH_OUTPUT:-/tmp/svcforge-gateway-$(basename "$0" .sh)-$(date +%Y%m%d-%H%M%S)}
gateways=${BENCH_GATEWAYS:-svcforge,nginx,envoy,traefik,apisix}
path=${BENCH_PATH:-health}
method=${BENCH_METHOD:-GET}
# upstream: the protocol gateways use to the backend (http or https).
upstream=${BENCH_UPSTREAM:-http}
backend_cpuset=${BENCH_BACKEND_CPUSET:-8-9}
backend_procs=${BENCH_BACKEND_GOMAXPROCS:-2}
client_cpuset=${BENCH_CLIENT_CPUSET:-10-11}
client_threads=${BENCH_CLIENT_THREADS:-2}
[[ -n $gateways ]] || { echo "empty BENCH_GATEWAYS" >&2; exit 1; }
[[ $upstream == http || $upstream == https ]] || { echo "BENCH_UPSTREAM must be http or https" >&2; exit 1; }
IFS=, read -ra gateway_values <<< "$gateways"

# bench_prepare MAX_CORES [ENVIRONMENT LINES]: validate settings for gateways
# on CPUs 0..MAX_CORES-1, build, record the environment and start the backend
# and client. Sets workdir and bindir and removes the containers on exit.
bench_prepare() {
  local max_cores=$1 extra=${2:-} command set name
  for command in go docker python3; do
    command -v "$command" > /dev/null || { echo "missing command: $command" >&2; exit 1; }
  done
  vm_cpus=$(docker info --format '{{.NCPU}}')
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
  trap 'remove_containers; rm -rf "$workdir"' EXIT
  remove_containers
  docker network inspect "$network" > /dev/null 2>&1 || docker network create "$network" > /dev/null

  local arch
  arch=$(docker version --format '{{.Server.Arch}}')
  (cd "$root" && for pkg in svcforgegw:gateway httpbackend:http-backend backend:grpc-backend streamload:streamload; do
    GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -o "$bindir/${pkg#*:}" "./bench/${pkg%%:*}" || exit 1
  done)

  cat > "$output/environment.txt" <<EOF
script=$(basename "$0")
date=$(date -u +%Y-%m-%dT%H:%M:%SZ)
revision=$(git -C "$root" rev-parse HEAD)
dirty=$(test -n "$(git -C "$root" status --porcelain)" && echo yes || echo no)
go=$(go version)
host=$(uname -sm) $(sysctl -n machdep.cpu.brand_string 2>/dev/null || true)
docker=$(docker version --format '{{.Server.Version}}') context=$(docker context show) vm_cpus=$vm_cpus
images=$(for name in "${gateway_values[@]}"; do printf '%s=%s ' "$name" "$(gateway_image "$name")"; done)
gateway_cpuset=0-(N-1) backend_cpuset=$backend_cpuset backend_gomaxprocs=$backend_procs
client_cpuset=$client_cpuset client_threads=$client_threads
$extra
EOF

  make_certs
  start_probe
  start_backend
  start_client
  wait_ready "$(target_url direct)" "$backend"
}

# start_gateways CORES: start every gateway at once on CPUs 0..CORES-1 and
# wait until each answers; only the one under load does work.
start_gateways() {
  local name
  for name in "${gateway_values[@]}"; do start_gateway "$name" "$1"; done
  for name in "${gateway_values[@]}"; do wait_ready "$(target_url "$name")" "sfb-gw-$name"; done
}

# stop_gateways LABEL: save each gateway's log as raw/NAME-LABEL.log and
# remove it.
stop_gateways() {
  local name
  for name in "${gateway_values[@]}"; do
    docker logs "sfb-gw-$name" > "$output/raw/$name-$1.log" 2>&1 || true
    docker rm -f "sfb-gw-$name" > /dev/null
  done
}
