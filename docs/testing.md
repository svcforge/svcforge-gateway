# Testing svcforge-gateway

Run from the repository root with Go 1.25 or newer. The tests below bind
loopback listeners and use mock upstreams; they do not access production.

## Go tests

```bash
go test ./...
go test -race ./gateway/...
```

With a workspace that includes both this checkout and the sibling
`service-forge` checkout, run both modules' default suites together:

```bash
go test -count=1 -timeout=150s ./... ../service-forge/...
```

Use `GOWORK=off go test ./...` to check the version of service-forge pinned
in this module instead of the local checkout. Fetching a dependency that
is not cached may require access to the private repository.

### Targeted proxy tests

```bash
go test -race ./gateway -count=10 -timeout=90s \
  -run '^(TestStreamClientAdaptivePool.*|TestStreamClientReusesReleasedConnectionWhileDialsAreFull|TestHTTPOriginSharesDialLimitAndRecoversAfterQueueTimeout|TestHTTPEventStreamClosesIdleUpstreamWhenClientDisconnects|TestHTTPRouteStreamsLargeResponses)$'
```

These cover reuse before opening new sockets, growth for busy upstreams,
per-origin dial queue timeouts and recovery, idle SSE disconnects, and
fixed-length/chunked downloads. Active idle-SSE disconnect detection is
tested on Linux and macOS; other systems use write failure or the stream
idle timeout to release the upstream connection.

On Linux, run the real-socket HTTP/HTTPS mixed load with 512 new downstream
requests and eight held SSE streams per case:

```bash
SVCFORGE_MIXED_CONCURRENCY=512 SVCFORGE_MIXED_PRECONNECT=0 \
  go test -v ./gateway -run '^TestHTTPProxyMixedConcurrency$' \
  -count=3 -timeout=90s
```

This sends SSE and JSON to the same endpoint with deliberately mismatched
`Accept` headers, checks large uploads/downloads, and injects expected
429/503/504 responses. These are expected outcomes, not load-test errors.
On macOS, set `SVCFORGE_MIXED_PRECONNECT=1` to measure concurrent requests
without a simultaneous TCP connection burst. The Linux and macOS modes
answer different questions: the listen backlog limits pending accepts,
not the total number of open connections.

For the gRPC paths, `go test -race ./gateway -run '^TestGRPCProxyMixedConcurrency$' -count=3`
mixes unary, server-streaming SSE, and WebSocket connections.

## Reproducing the nginx comparison

Use a dedicated, idle Docker context. The harness owns containers named
`sfb-*` and removes matching containers when it starts and exits. Do not
run multiple benchmarks simultaneously or use a context containing another
job's benchmark containers. With Colima, set `DOCKER_CONTEXT=colima` if that
is your benchmark context.

The following runs reproduce the selected load points with independent
containers for each point. The published comparison reused containers
across scenarios; compare throughput and latency under equal environment
and warm-up settings, and keep the memory sampling difference in mind.

```bash
export BENCH_GATEWAYS=svcforge,nginx BENCH_DIRECT=0
export BENCH_CORES=4 BENCH_SWEEP_CORES=4
export BENCH_RUNS=3 BENCH_WARMUP=2s BENCH_DURATION=3s

BENCH_CONNECTIONS=256 BENCH_SWEEP_CONNECTIONS=256 \
  BENCH_UPSTREAM=http BENCH_PATH=health bash bench/compare/run.sh

BENCH_CONNECTIONS=1024 BENCH_SWEEP_CONNECTIONS=1024 \
  BENCH_UPSTREAM=https BENCH_PATH=health bash bench/compare/run.sh

BENCH_CONNECTIONS=64 BENCH_SIZES=1048576 bash bench/compare/payload.sh
```

The clients still speak HTTP/1.1 to the gateway in the upstream HTTPS
test. The harness writes `environment.txt`, raw logs, `summary.csv`, and
`report.md` to its output directories. Record both Git revisions if using
a workspace, the Docker context, CPU layout, image versions, run lengths,
and errors. Report median RPS and latency percentiles across samples.
Container `memory.current` is a point-in-time snapshot; `memory.peak` is
cumulative for a container and cannot be assigned to an individual
scenario if the container is reused. Closed-loop wrk results are
comparative, not production SLOs.

- [Latest paired P99 and nginx results](../bench/compare/results-p99-2026-12-04.md)
- [Five-gateway rerun](../bench/compare/results-2026-12-04.md)
- [Cold and steady HTTPS follow-up](../bench/compare/results-perf-followup-2026-12-04.md)
