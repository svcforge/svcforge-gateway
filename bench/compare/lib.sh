#!/usr/bin/env bash
# Docker helpers for bench/compare/run.sh. Files are copied into containers
# with `docker cp` rather than bind-mounted, because Colima and Docker
# Desktop only share some host directories with the VM.

network=sfb-bench
client=sfb-client
backend=sfb-backend
alpine_image=alpine:3.20
client_image=svcforge-bench-client:alpine3.20

# gateway_image NAME (macOS ships bash 3.2: no associative arrays).
gateway_image() {
  case $1 in
    svcforge) echo "$alpine_image" ;;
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

start_backend() {
  create_container "$backend" "$backend_cpuset" "$alpine_image" \
    -e GOMAXPROCS="$backend_procs" -- /usr/local/bin/http-backend -addr 0.0.0.0:9101
  docker cp "$bindir/http-backend" "$backend:/usr/local/bin/http-backend" > /dev/null
  docker start "$backend" > /dev/null
}

start_client() {
  docker build -q -t "$client_image" -f "$here/client.Dockerfile" "$here" > /dev/null
  create_container "$client" "$client_cpuset" "$client_image" -- sleep infinity
  docker cp "$here/latency.lua" "$client:/latency.lua" > /dev/null
  docker start "$client" > /dev/null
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
    svcforge)
      create_container "$container" "$cpus" "$(gateway_image "$name")" -e GOMAXPROCS="$cores" -- \
        /usr/local/bin/svcforge-gateway -port 8080 -target 127.0.0.1:1 -http-target http://sfb-backend:9101 -pprof-addr 0.0.0.0:6060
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
  docker start "$container" > /dev/null
}

# target_url NAME: the URL the client loads for a gateway, or the backend
# itself for the "direct" baseline.
target_url() {
  if [[ $1 == direct ]]; then
    echo "http://$backend:9101/api/http/$path"
  else
    echo "http://sfb-gw-$1:8080/api/http/$path"
  fi
}

wait_ready() {
  local url=$1 container=$2
  for _ in {1..150}; do
    if docker exec "$client" curl -fsS -o /dev/null "$url" 2>/dev/null; then return 0; fi
    sleep 0.2
  done
  echo "not ready: $url" >&2
  docker logs --tail 30 "$container" >&2 || true
  return 1
}

# cpu_usec CONTAINER: cumulative CPU time of the container's cgroup (v2).
cpu_usec() {
  local value
  value=$(docker exec "$1" cat /sys/fs/cgroup/cpu.stat | awk '$1 == "usage_usec" { print $2 }')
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

svcforge_vars() {
  docker exec "$client" curl -fsS http://sfb-gw-svcforge:6060/debug/vars
}

# measure NAME CORES CONNECTIONS DURATION OUTFILE: one wrk run plus the CPU
# time each container used during it (and Go memstats for svcforge).
measure() {
  local name=$1 cores=$2 conn=$3 duration=$4 out=$5
  local container=$backend threads=$((conn < client_threads ? conn : client_threads))
  [[ $name != direct ]] && container="sfb-gw-$name"
  [[ $name == svcforge ]] && svcforge_vars > "$out.vars0.json"
  local gw0 be0 cl0 gw1 be1 cl1
  gw0=$(cpu_usec "$container"); be0=$(cpu_usec "$backend"); cl0=$(cpu_usec "$client")
  docker exec -e BENCH_METHOD="$method" "$client" \
    wrk -t"$threads" -c"$conn" -d"$duration" --timeout 5s -s /latency.lua "$(target_url "$name")" > "$out"
  gw1=$(cpu_usec "$container"); be1=$(cpu_usec "$backend"); cl1=$(cpu_usec "$client")
  [[ $name == svcforge ]] && svcforge_vars > "$out.vars1.json"
  printf 'CPU {"gateway":"%s","cores":%d,"connections":%d,"gateway_usec":%d,"backend_usec":%d,"client_usec":%d,"backend_cores":%d,"client_cores":%d}\n' \
    "$name" "$cores" "$conn" $((gw1 - gw0)) $((be1 - be0)) $((cl1 - cl0)) \
    "$(cpuset_count "$backend_cpuset")" "$(cpuset_count "$client_cpuset")" >> "$out"
}
