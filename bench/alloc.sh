#!/usr/bin/env bash
# Report B/op and allocs/op of the gateway hot paths with Go benchmarks:
# the HTTP upstream proxy (GET/POST, 15 B to 10 KiB) and the gRPC proxy with
# each plugin chain. bench/compare/run.sh reports the same numbers from a
# running gateway (allocs/req); this isolates the gateway code.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
output=${BENCH_OUTPUT:-/tmp/svcforge-gateway-alloc-$(date +%Y%m%d-%H%M%S).txt}
count=${BENCH_COUNT:-5}
benchtime=${BENCH_BENCHTIME:-1s}

cd "$root"
go test ./gateway -run '^$' -bench 'BenchmarkHTTPProxyParallel|BenchmarkProxyPluginChainParallel' \
  -benchmem -count "$count" -benchtime "$benchtime" | tee "$output"
echo "raw results: $output (compare runs with: benchstat $output)"
