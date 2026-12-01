#!/usr/bin/env bash
# Run repeatable loopback throughput and latency measurements.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
output=${BENCH_OUTPUT:-/tmp/svcforge-gateway-bench-$(date +%Y%m%d-%H%M%S)}
threads=${BENCH_THREADS:-8}
connections=${BENCH_CONNECTIONS:-32,128}
duration=${BENCH_DURATION:-5s}
warmup=${BENCH_WARMUP:-2s}
runs=${BENCH_RUNS:-3}
gateway_procs=${BENCH_GOMAXPROCS:-4}
backend_procs=${BENCH_BACKEND_GOMAXPROCS:-8}
grpc_backend_port=${BENCH_GRPC_BACKEND_PORT:-19100}
http_backend_port=${BENCH_HTTP_BACKEND_PORT:-19101}
gateway_port=${BENCH_GATEWAY_PORT:-18080}
core_port=${BENCH_CORE_PORT:-18082}
grpc_gateway_port=${BENCH_GRPC_GATEWAY_PORT:-18081}

for command in go wrk curl python3; do
  command -v "$command" >/dev/null || { echo "missing command: $command" >&2; exit 1; }
done
mkdir -p "$output"
bindir=$(mktemp -d)
pids=()
cleanup() {
  if ((${#pids[@]})); then
    kill "${pids[@]}" 2>/dev/null || true
    wait "${pids[@]}" 2>/dev/null || true
  fi
  rm -rf "$bindir"
}
trap cleanup EXIT

cd "$root"
go build -o "$bindir/grpc-backend" ./bench/backend
go build -o "$bindir/http-backend" ./bench/httpbackend
go build -o "$bindir/gateway" ./bench/svcforgegw
go build -o "$bindir/grpc-gateway" ./bench/grpcgatewaygw

cat > "$output/environment.txt" <<EOF
date=$(date -u +%Y-%m-%dT%H:%M:%SZ)
revision=$(git rev-parse HEAD)
dirty=$(test -n "$(git status --porcelain)" && echo yes || echo no)
go=$(go version)
wrk=$(wrk --version 2>&1 | head -1)
architecture=$(uname -m)
gateway_gomaxprocs=$gateway_procs
backend_gomaxprocs=$backend_procs
threads=$threads
connections=$connections
warmup=$warmup
duration=$duration
runs=$runs
core_access_log=/dev/null
EOF

GOMAXPROCS=$backend_procs "$bindir/grpc-backend" -addr "127.0.0.1:$grpc_backend_port" > "$output/grpc-backend.log" 2>&1 &
pids+=("$!")
GOMAXPROCS=$backend_procs "$bindir/http-backend" -addr "127.0.0.1:$http_backend_port" > "$output/http-backend.log" 2>&1 &
pids+=("$!")
GOMAXPROCS=$gateway_procs "$bindir/gateway" -port "$gateway_port" -target "127.0.0.1:$grpc_backend_port" -http-target "http://127.0.0.1:$http_backend_port" > "$output/gateway.log" 2>&1 &
pids+=("$!")
GOMAXPROCS=$gateway_procs "$bindir/gateway" -port "$core_port" -target "127.0.0.1:$grpc_backend_port" -http-target "http://127.0.0.1:$http_backend_port" -plugins core > /dev/null 2>&1 &
pids+=("$!")
GOMAXPROCS=$gateway_procs "$bindir/grpc-gateway" -addr "127.0.0.1:$grpc_gateway_port" -target "127.0.0.1:$grpc_backend_port" > "$output/grpc-gateway.log" 2>&1 &
pids+=("$!")

ready() {
  local url=$1
  for _ in {1..100}; do
    if curl -fsS -H 'X-API-Key: bench-key' "$url" > /dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "endpoint did not become ready: $url" >&2
  return 1
}
ready "http://127.0.0.1:$gateway_port/api/health"
ready "http://127.0.0.1:$core_port/api/health"
ready "http://127.0.0.1:$grpc_gateway_port/api/health"
ready "http://127.0.0.1:$gateway_port/api/http/health"
ready "http://127.0.0.1:$http_backend_port/api/http/health"

scenarios=(
  "grpc_off|http://127.0.0.1:$gateway_port/api/health"
  "grpc_core|http://127.0.0.1:$core_port/api/health"
  "grpc_gateway|http://127.0.0.1:$grpc_gateway_port/api/health"
)
for payload in health bytes/1024 bytes/10240; do
  label=${payload//\//_}
  scenarios+=(
    "http_direct_$label|http://127.0.0.1:$http_backend_port/api/http/$payload"
    "http_off_$label|http://127.0.0.1:$gateway_port/api/http/$payload"
    "http_core_$label|http://127.0.0.1:$core_port/api/http/$payload"
  )
done
# POST scenarios send a 64-byte JSON body (bench/post.lua) to the 15-byte route.
scenarios+=(
  "http_direct_post|http://127.0.0.1:$http_backend_port/api/http/health|post"
  "http_off_post|http://127.0.0.1:$gateway_port/api/http/health|post"
  "http_core_post|http://127.0.0.1:$core_port/api/http/health|post"
)

if [[ -n ${BENCH_SCENARIOS:-} ]]; then
  IFS=, read -ra selected_scenarios <<< "$BENCH_SCENARIOS"
  filtered=()
  for scenario in "${scenarios[@]}"; do
    name=${scenario%%|*}
    for selected in "${selected_scenarios[@]}"; do
      if [[ $name == "$selected" ]]; then filtered+=("$scenario"); break; fi
    done
  done
  if ((${#filtered[@]} == 0)); then
    echo "no matching BENCH_SCENARIOS" >&2
    exit 1
  fi
  scenarios=("${filtered[@]}")
fi

# measure NAME|URL[|post] CONNECTIONS DURATION [--latency]: run wrk for one
# scenario, adding the POST script when the scenario asks for it.
measure() {
  local name url kind
  IFS='|' read -r name url kind <<< "$1"
  local args=(-t"$threads" -c"$2" -d"$3" -H 'X-API-Key: bench-key')
  if [[ $kind == post ]]; then args+=(-s "$root/bench/post.lua"); fi
  if [[ -n ${4:-} ]]; then args+=("$4"); fi
  wrk "${args[@]}" "$url"
}

# The POST script must really send POST: the gRPC health route only accepts
# GET, so every request must come back as 405.
method_check=$(measure "method_check|http://127.0.0.1:$gateway_port/api/health|post" "$threads" 1s)
requests=$(sed -nE 's/^ *([0-9]+) requests in .*/\1/p' <<< "$method_check")
rejected=$(sed -nE 's/^ *Non-2xx or 3xx responses: ([0-9]+).*/\1/p' <<< "$method_check")
if [[ -z $requests || $requests != "${rejected:-}" ]]; then
  echo "bench/post.lua did not send POST: $requests requests, ${rejected:-0} rejected" >&2
  exit 1
fi

IFS=, read -ra connection_values <<< "$connections"
for conn in "${connection_values[@]}"; do
  for scenario in "${scenarios[@]}"; do
    measure "$scenario" "$conn" "$warmup" > "$output/${scenario%%|*}-c$conn-warm.txt"
  done
  for ((run=1; run<=runs; run++)); do
    for scenario in "${scenarios[@]}"; do
      name=${scenario%%|*}
      measure "$scenario" "$conn" "$duration" --latency > "$output/$name-c$conn-r$run.txt"
      echo "$name connections=$conn run=$run complete"
    done
  done
done
python3 "$root/bench/report.py" "$output"
echo "raw results: $output"
