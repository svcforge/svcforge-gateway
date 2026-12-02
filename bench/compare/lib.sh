#!/usr/bin/env bash
# Docker helpers for the bench/compare scripts. Files are copied into containers
# with `docker cp` rather than bind-mounted, because Colima and Docker
# Desktop only share some host directories with the VM.

network=sfb-bench
client=sfb-client
backend=sfb-backend
# The probe reads every container's cgroup files from the VM, so sampling
# runs on the client's CPUs instead of exec'ing into (and using CPU on) the
# container being measured.
probe=sfb-probe
alpine_image=alpine:3.20
client_image=svcforge-bench-client:alpine3.20

# gateway_image NAME (macOS ships bash 3.2: no associative arrays).
gateway_image() {
  case $1 in
    svcforge | svcforge-*) echo "$alpine_image" ;;
    nginx) echo nginx:1.27.3-alpine ;;
    envoy) echo envoyproxy/envoy:v1.32.3 ;;
    traefik) echo traefik:v3.2.5 ;;
    apisix) echo apache/apisix:3.11.0-debian ;;
    *) echo "unknown gateway: $1" >&2; return 1 ;;
  esac
}

remove_containers() {
  docker ps -aq --filter "name=^sfb-" | xargs -r docker rm -f > /dev/null
}

# cpuset FIRST COUNT: "FIRST-(FIRST+COUNT-1)".
cpuset() { echo "$1-$(($1 + $2 - 1))"; }

# create_container NAME CPUSET IMAGE [docker args...] -- [command...]
create_container() {
  local name=$1 cpus=$2 image=$3
  shift 3
  local opts=()
  while (($#)) && [[ $1 != -- ]]; do opts+=("$1"); shift; done
  [[ ${1:-} == -- ]] && shift
  docker create --name "$name" --network "$network" --cpuset-cpus "$cpus" \
    --ulimit nofile=65536:65536 ${opts[@]+"${opts[@]}"} "$image" "$@" > /dev/null
}

# render SOURCE WORKERS DEST: substitute __WORKERS__ in a config template.
render() { sed "s/__WORKERS__/$2/g" "$1" > "$3"; }

# The backend serves HTTP on 9101 and HTTPS on 9443 with a certificate for
# sfb-backend from make_certs; gateways trust it through /etc/sfb-ca.pem.
start_backend() {
  create_container "$backend" "$backend_cpuset" "$alpine_image" \
    -e GOMAXPROCS="$backend_procs" -- /usr/local/bin/http-backend -addr 0.0.0.0:9101 \
    -tls-addr 0.0.0.0:9443 -cert /etc/sfb-cert.pem -key /etc/sfb-key.pem
  docker cp "$bindir/http-backend" "$backend:/usr/local/bin/http-backend" > /dev/null
  docker cp "$workdir/tls/cert.pem" "$backend:/etc/sfb-cert.pem" > /dev/null
  docker cp "$workdir/tls/key.pem" "$backend:/etc/sfb-key.pem" > /dev/null
  docker start "$backend" > /dev/null
}

# make_certs: a self-signed CA certificate for sfb-backend (ECDSA P-256)
# in $workdir/tls, made with Go's generate_cert.go.
make_certs() {
  mkdir -p "$workdir/tls"
  (cd "$workdir/tls" && go run "$(go env GOROOT)/src/crypto/tls/generate_cert.go" \
    --host sfb-backend --ca --ecdsa-curve P256 --duration 72h 2> /dev/null) ||
    { echo "generating the backend certificate failed" >&2; exit 1; }
}

start_client() {
  docker build -q -t "$client_image" -f "$here/client.Dockerfile" "$here" > /dev/null
  create_container "$client" "$client_cpuset" "$client_image" -- sleep infinity
  docker cp "$here/latency.lua" "$client:/latency.lua" > /dev/null
  if [[ -f $bindir/streamload ]]; then
    docker cp "$bindir/streamload" "$client:/usr/local/bin/streamload" > /dev/null
  fi
  docker start "$client" > /dev/null
}

start_probe() {
  docker run -d --name "$probe" --cpuset-cpus "$client_cpuset" --pid host --cap-add SYS_PTRACE \
    -v /sys/fs/cgroup:/host-cgroup:ro "$alpine_image" sleep infinity > /dev/null
}

# cgroup_sh CONTAINER SCRIPT: run SCRIPT in the probe with $d set to the
# container's cgroup directory (cgroupfs or systemd layout).
cgroup_sh() {
  local id
  id=$(docker inspect -f '{{.Id}}' "$1")
  docker exec -e ID="$id" "$probe" sh -c \
    'd=/host-cgroup/docker/$ID; [ -d "$d" ] || d=$(find /host-cgroup -maxdepth 3 -type d -name "*$ID*" | head -1); '"$2"
}

# svcforge_args NAME: command-line flags for svcforge or a variant:
# svcforge-pN adds N synthetic pass-through plugins, svcforge-core the five
# core plugins. svcforge_extra (for example "-streams") is appended.
svcforge_args() {
  local args=(-port 8080 -target "${svcforge_grpc_target:-127.0.0.1:1}" -http-target http://sfb-backend:9101
    -down-target http://sfb-backend:9199 -https-target https://sfb-backend:9443 -pprof-addr 0.0.0.0:6060)
  case $1 in
    svcforge) ;;
    svcforge-core) args+=(-plugins core) ;;
    svcforge-p[0-9]*) args+=(-plugin-count "${1#svcforge-p}") ;;
    *) echo "unknown svcforge variant: $1" >&2; return 1 ;;
  esac
  echo "${args[@]}" ${svcforge_extra:-}
}

# start_gateway NAME CORES: (re)start one gateway pinned to CORES CPUs with
# CORES workers, listening on :8080 inside the bench network.
start_gateway() {
  local name=$1 cores=$2 container="sfb-gw-$1" cfg="$workdir/$1"
  local cpus
  cpus=$(cpuset 0 "$cores")
  docker rm -f "$container" > /dev/null 2>&1 || true
  mkdir -p "$cfg"
  case $name in
    svcforge | svcforge-*)
      # stdout (startup and access logs) goes to /dev/null rather than the
      # Docker log driver; errors still reach stderr.
      local args
      args=$(svcforge_args "$name")
      # shellcheck disable=SC2086 # args is a flag list
      # Go reads extra trusted roots from SSL_CERT_FILE.
      create_container "$container" "$cpus" "$(gateway_image "$name")" -e GOMAXPROCS="$cores" \
        -e SSL_CERT_FILE=/etc/sfb-ca.pem -- \
        sh -c 'exec /usr/local/bin/svcforge-gateway "$@" > /dev/null' svcforge-gateway $args
      docker cp "$bindir/gateway" "$container:/usr/local/bin/svcforge-gateway" > /dev/null ;;
    nginx)
      create_container "$container" "$cpus" "$(gateway_image "$name")"
      render "$here/gateways/nginx.conf" "$cores" "$cfg/nginx.conf"
      docker cp "$cfg/nginx.conf" "$container:/etc/nginx/nginx.conf" > /dev/null ;;
    envoy)
      create_container "$container" "$cpus" "$(gateway_image "$name")" -- \
        envoy -c /etc/envoy/envoy.yaml --concurrency "$cores" -l warn
      docker cp "$here/gateways/envoy.yaml" "$container:/etc/envoy/envoy.yaml" > /dev/null ;;
    traefik)
      create_container "$container" "$cpus" "$(gateway_image "$name")" -e GOMAXPROCS="$cores" -- \
        traefik --configFile=/traefik.yml
      docker cp "$here/gateways/traefik.yml" "$container:/traefik.yml" > /dev/null
      docker cp "$here/gateways/traefik-dynamic.yml" "$container:/traefik-dynamic.yml" > /dev/null ;;
    apisix)
      create_container "$container" "$cpus" "$(gateway_image "$name")"
      render "$here/gateways/apisix-config.yaml" "$cores" "$cfg/config.yaml"
      docker cp "$cfg/config.yaml" "$container:/usr/local/apisix/conf/config.yaml" > /dev/null
      docker cp "$here/gateways/apisix.yaml" "$container:/usr/local/apisix/conf/apisix.yaml" > /dev/null ;;
    *) echo "unknown gateway: $name" >&2; return 1 ;;
  esac
  docker cp "$workdir/tls/cert.pem" "$container:/etc/sfb-ca.pem" > /dev/null
  docker start "$container" > /dev/null
}

# target_url NAME [ROUTE]: the URL the client loads for a gateway, or the
# backend itself for the "direct" baseline. ROUTE is the path after /api/,
# by default $upstream/$path (http/... or https/...); the direct baseline
# for an https/ route uses the backend's HTTPS port.
target_url() {
  local route=${2:-$upstream/$path}
  if [[ $1 == direct && $route == https/* ]]; then
    echo "https://$backend:9443/api/$route"
  elif [[ $1 == direct ]]; then
    echo "http://$backend:9101/api/$route"
  else
    echo "http://sfb-gw-$1:8080/api/$route"
  fi
}

wait_ready() {
  local url=$1 container=$2
  for _ in {1..150}; do
    # -k: the direct HTTPS baseline uses the self-signed backend certificate.
    if docker exec "$client" curl -kfsS -o /dev/null -H 'X-API-Key: bench-key' "$url" 2>/dev/null; then return 0; fi
    sleep 0.2
  done
  echo "not ready: $url" >&2
  docker logs --tail 30 "$container" >&2 || true
  return 1
}

# cpu_usec CONTAINER: cumulative CPU time of the container's cgroup (v2).
cpu_usec() {
  local value
  value=$(cgroup_sh "$1" 'awk '"'"'$1 == "usage_usec" { print $2 }'"'"' "$d/cpu.stat"')
  [[ -n $value ]] || { echo "no cgroup v2 cpu.stat usage_usec in $1" >&2; return 1; }
  echo "$value"
}

# cpuset_count SET / cpuset_max SET: CPUs in, and highest CPU of, "8-9,11".
cpuset_count() {
  local total=0 part
  for part in ${1//,/ }; do total=$((total + ${part#*-} - ${part%-*} + 1)); done
  echo "$total"
}
cpuset_max() {
  local max=0 part
  for part in ${1//,/ }; do if ((${part#*-} > max)); then max=${part#*-}; fi; done
  echo "$max"
}

# memory_bytes CONTAINER FILE: a cgroup v2 memory counter (memory.current or
# memory.peak); 0 when the kernel does not provide it.
memory_bytes() {
  cgroup_sh "$1" "cat \"\$d/$2\" 2>/dev/null || echo 0"
}

# process_count CONTAINER / fd_count CONTAINER: processes and threads (the
# cgroup's pids.current), and open file descriptors across its processes.
process_count() { cgroup_sh "$1" 'cat "$d/pids.current"'; }
fd_count() {
  cgroup_sh "$1" 'n=0; for p in $(cat "$d/cgroup.procs"); do n=$((n + $(ls "/proc/$p/fd" 2>/dev/null | wc -l))); done; echo $n'
}

svcforge_vars() {
  docker exec "$client" curl -fsS "http://sfb-gw-$1:6060/debug/vars"
}

# gateway_container NAME: the container measured for NAME.
gateway_container() {
  if [[ $1 == direct ]]; then echo "$backend"; else echo "sfb-gw-$1"; fi
}

# wrk_run NAME CONNECTIONS DURATION ROUTE: run wrk with latency.lua against
# one gateway. Honors $method, $body_bytes and $count_status. Every request
# carries the bench API key (required by svcforge-core, ignored elsewhere).
wrk_run() {
  local threads=$(($2 < client_threads ? $2 : client_threads))
  docker exec -e BENCH_METHOD="$method" -e BENCH_BODY_BYTES="${body_bytes:-0}" \
    -e BENCH_STATUS="${count_status:-}" "$client" \
    wrk -t"$threads" -c"$2" -d"$3" --timeout 5s -H 'X-API-Key: bench-key' -s /latency.lua "$(target_url "$1" "$4")"
}

# measure NAME CORES CONNECTIONS DURATION OUTFILE [ROUTE]: one wrk run plus
# the CPU time each container used during it, the gateway's memory, and Go
# memstats for svcforge variants.
measure() {
  local name=$1 cores=$2 conn=$3 duration=$4 out=$5 route=${6:-}
  local container
  container=$(gateway_container "$name")
  [[ $name == svcforge* ]] && svcforge_vars "$name" > "$out.vars0.json"
  local gw0 be0 cl0 gw1 be1 cl1
  gw0=$(cpu_usec "$container"); be0=$(cpu_usec "$backend"); cl0=$(cpu_usec "$client")
  wrk_run "$name" "$conn" "$duration" "$route" > "$out"
  gw1=$(cpu_usec "$container"); be1=$(cpu_usec "$backend"); cl1=$(cpu_usec "$client")
  [[ $name == svcforge* ]] && svcforge_vars "$name" > "$out.vars1.json"
  printf 'CPU {"gateway":"%s","cores":%d,"connections":%d,"gateway_usec":%d,"backend_usec":%d,"client_usec":%d,"backend_cores":%d,"client_cores":%d,"gateway_mem_bytes":%d,"gateway_mem_peak_bytes":%d}\n' \
    "$name" "$cores" "$conn" $((gw1 - gw0)) $((be1 - be0)) $((cl1 - cl0)) \
    "$(cpuset_count "$backend_cpuset")" "$(cpuset_count "$client_cpuset")" \
    "$(memory_bytes "$container" memory.current)" "$(memory_bytes "$container" memory.peak)" >> "$out"
}
