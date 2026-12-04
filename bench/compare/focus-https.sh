#!/usr/bin/env bash
# Focused recheck of the two open upstream TLS questions (macOS Bash 3.2+).
# Dry run unless --run is given. Use an idle, dedicated Colima context:
# the existing harness uses fixed sfb-* container names and a shared network.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
context=${BENCH_FOCUS_CONTEXT:-colima}
mode=${1:---dry-run}
if (( $# > 1 )); then mode=invalid; fi
case "$mode" in
  --help|-h) echo "Usage: bash bench/compare/focus-https.sh [--dry-run | --run]"; exit 0 ;;
  --dry-run|--run) ;;
  *) printf 'Unknown argument: %s (see --help)\n' "$mode" >&2; exit 2 ;;
esac

# Reproduce the 12-vCPU run's CPU placement and sample settings.
export BENCH_GATEWAYS=svcforge,nginx,envoy BENCH_DIRECT=1 BENCH_SWEEP_CORES=4
export BENCH_CONNECTIONS=1024 BENCH_HTTPS_PAYLOAD=65536
export BENCH_METHOD=GET BENCH_BODY_BYTES=0 BENCH_BACKEND_CPUSET=8-9
export BENCH_BACKEND_GOMAXPROCS=2 BENCH_CLIENT_CPUSET=10-11 BENCH_CLIENT_THREADS=2
export BENCH_WARMUP=3s BENCH_DURATION=10s BENCH_RUNS=3

revision=$(git -C "$root" rev-parse --short HEAD)
printf 'Revision: %s | Docker context: %s\n' "$revision" "$context"
printf 'GET 15 B @ 1024 connections; GET 64 KiB @ 64 connections\n'
printf 'HTTP and HTTPS upstream; direct, svcforge, nginx, Envoy\n'
printf '4 gateway cores; 3 x 10s per point, 3s warm-up (about 9 min plus setup)\n'
case "$mode" in
  --dry-run) printf 'Dry run: no Docker calls. Use --run to start.\n'; exit 0 ;;
esac

# Pin the context even if the caller had DOCKER_HOST set. Never use the
# user's active Docker context implicitly, and don't remove old containers.
unset DOCKER_HOST
export DOCKER_CONTEXT="$context"
active=$(docker ps -a --filter 'name=^sfb-' --format '{{.Names}}')
if [[ -n $active ]]; then
  printf 'Refusing to start: %s already has sfb-* containers:\n%s\n' "$context" "$active" >&2
  exit 1
fi
printf 'Use this dedicated context for no other benchmark while this runs.\n'
BENCH_OUTPUT=$(mktemp -d "${TMPDIR:-/tmp}/svcforge-focus-https.XXXXXX")
export BENCH_OUTPUT
printf 'Output: %s\n' "$BENCH_OUTPUT"
exec bash "$here/https.sh"
