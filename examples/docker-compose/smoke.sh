#!/usr/bin/env bash
set -euo pipefail
base="http://127.0.0.1:${GATEWAY_PORT:-18080}"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

chat() {
  local req=$1 accept=$2
  shift 2
  curl -fsS -H 'Content-Type: application/json' -H "Accept: $accept" -d "$req" "$@" "$base/v1/chat/completions"
}

catalog_ready=0
for ((i=0; i<30; i++)); do
  if curl -fsS --max-time 2 "$base/api/v1/catalog/items/42" >"$tmp/catalog" 2>/dev/null && grep -q '"demo-42"' "$tmp/catalog"; then
    catalog_ready=1
    break
  fi
  sleep 1
done
if [[ $catalog_ready != 1 ]]; then
  echo 'FAIL: Consul 动态 gRPC 路由未就绪，检查 docker compose logs consul catalog gateway' >&2
  exit 1
fi
echo 'PASS: Consul 动态发现 → HTTP/JSON → catalog gRPC'

chat '{"stream":false}' 'text/event-stream' --max-time 5 -D "$tmp/json-headers" >"$tmp/json"
grep -Eiq '^content-type: application/json' "$tmp/json-headers"
grep -Fq '"mock-json"' "$tmp/json"
echo 'PASS: 即使客户端 Accept 请求 SSE，上游 JSON 仍按 JSON 转发'

rc=0
chat '{"stream":true}' 'application/json' --no-buffer --max-time 2 -D "$tmp/early-headers" >"$tmp/early" 2>"$tmp/early-error" || rc=$?
if [[ $rc != 28 ]] || ! grep -Eiq '^content-type: text/event-stream' "$tmp/early-headers" || ! grep -Fq 'data: {"message":"mock-first"}' "$tmp/early" || grep -Fq 'data: [DONE]' "$tmp/early"; then
  echo "FAIL: SSE 首帧未在上游结束前到达 (curl=$rc)" >&2
  cat "$tmp/early-error" >&2
  exit 1
fi
echo 'PASS: 客户端 Accept 为 JSON，但 SSE 首帧在 2 秒内到达；上游仍未结束'
chat '{"stream":true}' 'application/json' --no-buffer --max-time 8 >"$tmp/full"
grep -Fq 'data: {"message":"mock-first"}' "$tmp/full"
grep -Fq 'data: [DONE]' "$tmp/full"
echo 'PASS: SSE 完整转发到 [DONE]'
