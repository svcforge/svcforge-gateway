#!/usr/bin/env bash
# Large payloads: download (GET) and upload (POST) of 64 KiB, 256 KiB and
# 1 MiB through every gateway, by running run.sh once per size and
# direction at fixed cores and connections, then merging the summaries.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
output=${BENCH_OUTPUT:-/tmp/svcforge-gateway-payload-$(date +%Y%m%d-%H%M%S)}
sizes=${BENCH_SIZES:-65536,262144,1048576}
cores=${BENCH_SWEEP_CORES:-4}
connections=${BENCH_CONNECTIONS:-64}
IFS=, read -ra size_values <<< "$sizes"

for size in "${size_values[@]}"; do
  echo "== GET $size bytes"
  BENCH_OUTPUT="$output/get-$size" BENCH_PATH="bytes/$size" BENCH_METHOD=GET \
    BENCH_CORES="$cores" BENCH_SWEEP_CORES="$cores" BENCH_CONNECTIONS="$connections" \
    BENCH_SWEEP_CONNECTIONS="$connections" bash "$here/run.sh" > "$output-get-$size.log" 2>&1
  echo "== POST $size bytes"
  BENCH_OUTPUT="$output/post-$size" BENCH_PATH=health BENCH_METHOD=POST BENCH_BODY_BYTES="$size" \
    BENCH_CORES="$cores" BENCH_SWEEP_CORES="$cores" BENCH_CONNECTIONS="$connections" \
    BENCH_SWEEP_CONNECTIONS="$connections" bash "$here/run.sh" > "$output-post-$size.log" 2>&1
done
mv "$output"-*.log "$output/"
python3 "$here/payload_report.py" "$output"
echo "raw results: $output"
