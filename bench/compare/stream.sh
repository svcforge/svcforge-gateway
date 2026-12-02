#!/usr/bin/env bash
# Streaming through svcforge (other gateways are not compared: they do not
# bridge WebSocket or SSE to gRPC):
#
#   ws   WebSocket <-> bidirectional gRPC echo: each connection sends a
#        64-byte frame and waits for the echo; frames/s and round-trip time
#   sse  server-streaming gRPC as Server-Sent Events: each client opens the
#        feed, reads 100 events of 64 bytes, and repeats; streams/s,
#        events/s, time to first event and to the end of the stream
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
# shellcheck source=lib.sh
source "$here/lib.sh"
BENCH_GATEWAYS=svcforge
# shellcheck source=common.sh
source "$here/common.sh"

cores=${BENCH_SWEEP_CORES:-4}
duration=${BENCH_DURATION:-10s}
ws_connections=${BENCH_WS_CONNECTIONS:-1,64,256,1024}
sse_connections=${BENCH_SSE_CONNECTIONS:-1,16,64,256}
sse_events=${BENCH_SSE_EVENTS:-100}
grpc=sfb-grpc

bench_prepare "$cores" "cores=$cores duration=$duration ws_connections=$ws_connections
sse_connections=$sse_connections sse_events=$sse_events frame_bytes=64"

create_container "$grpc" "$backend_cpuset" "$alpine_image" -e GOMAXPROCS="$backend_procs" -- \
  /usr/local/bin/grpc-backend -addr 0.0.0.0:9100
docker cp "$bindir/grpc-backend" "$grpc:/usr/local/bin/grpc-backend" > /dev/null
docker start "$grpc" > /dev/null
svcforge_grpc_target=$grpc:9100 svcforge_extra=-streams start_gateways "$cores"

# stream_run MODE CONNECTIONS URL OUT: one streamload run plus the CPU time
# and memory of the gateway and the gRPC backend.
stream_run() {
  local gw=sfb-gw-svcforge gw0 be0 cl0 gw1 be1 cl1
  gw0=$(cpu_usec "$gw"); be0=$(cpu_usec "$grpc"); cl0=$(cpu_usec "$client")
  docker exec "$client" streamload -mode "$1" -conns "$2" -duration "$duration" -events "$sse_events" -url "$3" > "$4"
  gw1=$(cpu_usec "$gw"); be1=$(cpu_usec "$grpc"); cl1=$(cpu_usec "$client")
  printf 'CPU {"gateway_usec":%d,"backend_usec":%d,"client_usec":%d,"cores":%d,"backend_cores":%d,"client_cores":%d,"gateway_mem_bytes":%d,"gateway_mem_peak_bytes":%d}\n' \
    $((gw1 - gw0)) $((be1 - be0)) $((cl1 - cl0)) "$cores" "$(cpuset_count "$backend_cpuset")" \
    "$(cpuset_count "$client_cpuset")" "$(memory_bytes "$gw" memory.current)" "$(memory_bytes "$gw" memory.peak)" >> "$4"
  echo "$1 connections=$2: $(sed -nE 's/^STREAM (.*)/\1/p' "$4")"
}

IFS=, read -ra values <<< "$ws_connections"
for conn in "${values[@]}"; do
  stream_run ws "$conn" ws://sfb-gw-svcforge:8080/ws/echo "$output/raw/ws-c$conn.txt"
done
IFS=, read -ra values <<< "$sse_connections"
for conn in "${values[@]}"; do
  stream_run sse "$conn" "http://sfb-gw-svcforge:8080/sse/feed?service=$sse_events" "$output/raw/sse-c$conn.txt"
done
stop_gateways streams
docker logs "$grpc" > "$output/raw/grpc-backend.log" 2>&1 || true

python3 "$here/stream_report.py" "$output"
echo "raw results: $output"
