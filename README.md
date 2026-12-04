# svcforge-gateway

Service Forge's REST/JSON to gRPC gateway, extracted as an independent Go module.
The core `service-forge` module does not import this module. Applications may
compose the gateway with Service Forge's `app` runtime or run a gateway process
separately from their gRPC services.

## Quickstart

If you have access to the gateway checkout, start the local example:

```bash
go run ./basic-service
```

In a second terminal:

```bash
curl -fsS http://127.0.0.1:8080/api/v1/ping
```

The example binds to loopback and uses in-memory adapters; it is not
a production deployment. See [Contributing](CONTRIBUTING.md) for tests
and the [open-source release checklist](docs/open-source-release.md)
for publication steps.

### Docker Compose demo

Run the gateway with Consul, a mock gRPC service, and a mock HTTP upstream.
The smoke test checks dynamic route discovery and automatic JSON/SSE
forwarding on the same HTTP endpoint. Only Docker Compose and curl are
needed on the host.

```bash
cd examples/docker-compose
docker compose up -d --build
bash smoke.sh
docker compose down
```

See the [Compose demo](examples/docker-compose/README.md) for a step-by-step
test that brings the gRPC route online without restarting the gateway.

## Local development

If you work on the gateway and a sibling `service-forge` checkout together,
use a local `go.work` to link both modules. Run the gateway tests with:

```bash
go test ./gateway/...
go test -race ./gateway/...
```

See the [testing guide](docs/testing.md) for the two-module suite, 512-client
mixed proxy test, and commands to reproduce the nginx comparison.
`basic-service` is a minimal standalone gateway process. The `bench` directory
contains the benchmark backend and gateway examples.

## Use from Go

```go
import "github.com/svcforge/svcforge-gateway/gateway"

// Add gateway.New() to app.WithModules(...).
```

The gateway uses configuration, lifecycle, error and registry packages
from the public [Service Forge](https://github.com/svcforge/service-forge)
module. Its version is pinned in `go.mod`; a sibling checkout is optional.
The release build check verifies the module without GitHub credentials
or a local Go workspace.

## gRPC upstream routes

For a route with `rpc`, the gateway selects the downstream handler at
startup from the registered proxy for that method: a unary invoker gives a
normal response (default method POST); a server-streaming proxy gives SSE
(default GET); and a bidirectional proxy gives a GET WebSocket endpoint.
The route config no longer has a `stream` field; remove it from existing
YAML and Go configuration literals. If both a unary and a streaming proxy
are registered for the same RPC, the gateway fails startup rather than
choosing between them.

## HTTP upstream routes

An HTTP route has an `http://` or `https://` target and no `rpc`. Existing
routes with `rpc` continue to proxy to gRPC. For example:

```yaml
gateway:
  routes:
    - name: catalog
      method: GET
      path: /api/catalog/*
      target: http://127.0.0.1:3000
      timeout: 3s
```

Use `method: "*"` to forward every HTTP method on the route. If omitted,
an HTTP route defaults to GET.

The gateway talks HTTP/1.1 to every upstream, over TLS for `https://`
targets, and can share four pipeline connections per route. A connection
does not accept another request until the current response headers confirm
a finite, reusable response. Then the next request can be sent while the
current body is read. Unknown-length responses keep the slot until complete;
an SSE response holds it until the stream ends. Requests waiting for
`100 Continue` and requests when no pipeline slot is available use an
ordinary keep-alive pool shared per upstream origin. Its initial soft
limit is 64 connections for HTTP and 128 for HTTPS. Waiting requests can
reuse a socket as soon as it is released. If requests keep waiting, the
pool grows up to its existing hard limit of 1024 connections. This is
not a cap on downstream clients, and it does not change the separate
upload and large-response pools.

Per upstream origin, at most 24 TCP/TLS connections can be established
at once, shared across pipelines and all pools. Reuse does not take
a dial slot. Pool waits respect the route `timeout` (504); the fallback
pool wait limit is 30 seconds (503). A failed upstream pipeline dial
backs off for 100 ms before another attempt. A truncated buffered body
returns 503; if headers of a streamed response have already gone out,
the gateway closes the downstream connection instead of returning a
new status. The client-to-gateway protocol is unaffected.

Large responses are streamed. Once a route returns a body larger than
256 KiB, its requests for the next 10 seconds use a separate keep-alive
pool (at most 1024 connections, one request per connection), and bodies
larger than 256 KiB, or of unknown length that grow past it, are passed to
the client as they arrive instead of being held in memory. On such a
route:

- The route `timeout` covers sending the request and receiving the
  response headers, plus the first 256 KiB of a body of unknown length.
  After that, each read from the upstream and each write to the client
  must make progress within 60 seconds (like nginx's
  `proxy_read_timeout` and `send_timeout`).
- Smaller bodies are read whole as before, and one cut short answers 503.
  A streamed body cut short, by the upstream closing or resetting the
  connection or by a timeout, closes the client connection: the status and
  headers are already sent, and nginx, Envoy, Traefik and APISIX do the
  same. Clients should check that a body matches its `Content-Length`, or
  ended with the last chunk.
- An HTTP/1.0 client receives a body of unknown length whole, with a
  `Content-Length`, since it cannot read chunked encoding.
- Trailers on a streamed chunked body are not forwarded.

Large request bodies are streamed too. A body over 256 KiB, or chunked,
sent to an HTTP route is forwarded as it arrives, on a per-route pool of
its own, so slow uploads cannot take the connections other requests
need. Every other body, including all bodies for gRPC routes, plugins
and your own handlers, is read whole first, as before. For a streamed
upload:

- Each read from the client and write to the upstream must make
  progress within 60 seconds; the route `timeout` starts once the body is
  sent and covers the response headers.
- A body over the gateway's body limit (Fiber's `BodyLimit`, 4 MiB by
  default) answers 413, one the client stops sending 408, and one cut
  short or malformed 400; each closes the connection.
- An upstream that answers without reading the body, such as with 401
  or 413, has its response forwarded.
- A request whose body was streamed is never resent.
- The gateway reads and discards a body the handler did not read (5
  seconds per read, 30 seconds in all) before taking the next request
  on the connection, or closes the connection.

The gateway keeps `multipart/form-data` bodies as sent; handlers that
need the form still get it from `c.MultipartForm()`.

When a pipelined connection fails, every request on it that is still
waiting for a response fails with it. Bodyless GET, HEAD and OPTIONS
requests, and requests that were never written, are resent once on a new
connection. Other requests (POST, PUT, PATCH, DELETE, or any request with a
body) are not resent, because the upstream may already have processed
them: the client receives 503, or 504 after a timeout, and should retry
only if the operation is idempotent, for example by sending an idempotency
key.

The upstream, and anything between it and the gateway, must handle HTTP/1.1
pipelined requests correctly; common servers such as Go `net/http`,
fasthttp and nginx do. Upstreams answer the requests on one connection in
order, so a slow response would delay every request queued behind it. The
gateway watches for this: when a pipelined connection has waited more than
20 ms for a response, the route stops pipelining for 5 seconds and sends
every request through the keep-alive pool, where each request has its own
connection. Pipelining resumes after the cooldown, still gated by response headers.
An upstream that usually
takes longer than 20 ms per response (a remote network, a database behind
it) keeps its route on the pool, with one connection per concurrent
request. Give HTTP routes a `timeout`. The
[December 2026 results](bench/results-2026-12-01.md) show the throughput for
GET and POST requests. HTTP/2 upstreams (h2c and ALPN `h2`) were measured
during development and removed because they were slower than pipelined
HTTP/1.1 on this path.

The gateway forwards the incoming path and query string. A path on the target
is prepended to the incoming path; for example, target
`https://example.com/v2` and request `/api/catalog/items?id=1` become
`https://example.com/v2/api/catalog/items?id=1`. Request bodies, end-to-end
headers, upstream status codes and response bodies are passed through. Global
and route-level gateway plugins apply to HTTP routes as they do to gRPC routes.

Ordinary HTTP routes automatically detect an upstream
`Content-Type: text/event-stream` and flush headers and events as they arrive
to HTTP/1.1 clients. The decision does not use the client's `Accept` header
or request body. The same endpoint, such as `POST /v1/chat/completions`, can
return an ordinary JSON response, including errors, with no per-route
stream setting. After SSE headers, the progress timeout governs the
response, not the route's initial response deadline. On Linux and macOS,
a downstream TCP disconnect also cancels an idle SSE stream without
waiting for another upstream event.

HTTP routes do not yet support WebSocket upgrades, service discovery, retry,
circuit breaker, gRPC connection pool settings, or claim-to-metadata forwarding.

## Performance benchmarks

Run the [benchmark suite](bench/run.sh) from the repository root with
`bash bench/run.sh`. It builds the local gateway and upstream binaries, then
measures HTTP and gRPC routes with `wrk` at 32 and 128 connections. It includes
direct HTTP upstream and grpc-gateway reference scenarios, tests 15-byte,
1 KiB and 10 KiB HTTP GET responses and a POST with a small JSON body
(`bench/post.lua`), and repeats each measurement three times. Before
measuring, it checks that the POST script really sends POST.
The script keeps raw `wrk` output and a CSV summary in a timestamped `/tmp`
directory. `BENCH_OUTPUT`, `BENCH_DURATION`, `BENCH_RUNS`, and
`BENCH_CONNECTIONS` can override defaults. `BENCH_SCENARIOS` accepts a
comma-separated list of scenario names for focused reruns. See the
[December 1 historical report](bench/results-2026-12-01.md) for its full matrix
and measurement conditions.

### Latest macOS loopback results

Measured on 2026-12-04 at revision `2bea7bc`, on Apple M5 Pro, macOS arm64,
Go 1.27.4 and wrk 4.2.0, with client, gateway and backends on one host over
loopback. The gateway used `GOMAXPROCS=4` and the backends used 8. Each value
is the median of three 5-second runs with 8 wrk threads and a 2-second warm-up
per scenario and connection count. "Five plugins" enables recovery, access
logging (to `/dev/null`), rate limiting, API key authentication and Prometheus
metrics.

| Scenario | RPS, 32 conn | RPS, 128 conn | P99, 128 conn |
| --- | ---: | ---: | ---: |
| gRPC via svcforge | 99,079 | 124,218 | 1.930 ms |
| gRPC via svcforge, five plugins | 97,335 | 118,563 | 2.150 ms |
| gRPC via grpc-gateway v2 (reference) | 87,471 | 98,092 | 2.440 ms |
| HTTP GET 15 B via svcforge | 86,978 | 89,515 | 1.740 ms |
| HTTP GET 15 B via svcforge, five plugins | 88,715 | 89,312 | 1.870 ms |
| HTTP GET 1 KiB via svcforge | 85,508 | 89,004 | 1.910 ms |
| HTTP GET 10 KiB via svcforge | 65,910 | 64,966 | 3.040 ms |
| HTTP POST small JSON via svcforge | 88,278 | 85,732 | 1.850 ms |
| HTTP POST small JSON via svcforge, five plugins | 85,426 | 88,372 | 1.870 ms |
| HTTP GET 15 B direct, no gateway (reference) | 153,452 | 156,331 | 1.020 ms |

All 60 measured runs completed without non-success responses or wrk socket
errors. Compared with the [December 1 baseline at `33c91eb`](bench/results-2026-12-01.md),
gRPC throughput was within 2% at 128 connections. HTTP proxy throughput
was 19–27% lower across these 128-connection scenarios; the 15-byte GET
without plugins went from 120,840 to 89,515 RPS and from 1.46 to 1.74 ms
P99. Direct HTTP throughput changed by less than 1%. The measurements were
made on different dates, so they do not isolate the effect of any one
change.

The direct row shows the cost of the extra proxy hop on this host. gRPC and
HTTP rows use different backends and response formats, so they are not an
interchangeable ranking. These loopback results do not measure slow
upstreams, larger bodies, TLS, Linux, or traffic between machines.

For CPU profiling, the benchmark gateway accepts `-pprof-addr
127.0.0.1:6060`. While it is under load, capture a profile with
`curl -o cpu.pprof 'http://127.0.0.1:6060/debug/pprof/profile?seconds=10'`
and inspect it with `go tool pprof -top cpu.pprof`. Bind this diagnostic
endpoint only to loopback.

### Latest nginx comparison

Same-session Colima Linux comparison of svcforge at `457ae01` and
nginx 1.27.3, with four gateway vCPUs, 2 s warm-up and three alternating
3 s samples. RPS and P99 are medians. Memory is the median of end-of-run
container samples, not application heap or an isolated per-scenario peak.

| Scenario | svcforge RPS / P99 / memory | nginx RPS / P99 / memory |
| --- | ---: | ---: |
| 15 B HTTP, 256 connections | 226,498 / 2.76 ms / 22.0 MiB | 300,948 / 4.24 ms / 31.9 MiB |
| 15 B HTTPS upstream, 1024 connections | 164,376 / 10.60 ms / 70.2 MiB | 171,734 / 11.49 ms / 80.4 MiB |
| 1 MiB download, 64 connections | 15,844 / 9.45 ms / 87.5 MiB | 6,735 / 13.63 ms / 80.4 MiB |
| 1 MiB upload, 64 connections | 13,296 / 12.54 ms / 57.3 MiB | 7,137 / 14.59 ms / 79.6 MiB |

No request errors were observed. nginx led in small-response throughput
and P50; svcforge had lower P99 at these points and higher 1 MiB throughput.
The [P99 follow-up](bench/compare/results-p99-2026-12-04.md) includes P50,
memory peaks, and the before/after test against the previous svcforge
pool. See also the [five-gateway rerun](bench/compare/results-2026-12-04.md)
and the [cold vs. steady HTTPS follow-up](bench/compare/results-perf-followup-2026-12-04.md).
These results describe this setup, not a production SLO.

### Gateway comparison

`bash bench/compare/run.sh` compares svcforge with nginx, Envoy, Traefik
and APISIX (pinned image versions in `bench/compare/lib.sh`), plus the
backend without a gateway. Every process runs in Docker on one bridge
network, so each gateway pays the same virtual-network cost. The gateway is
pinned to CPUs `0..N-1` and runs N workers (`GOMAXPROCS`,
`worker_processes` or `--concurrency`), the backend and `wrk` get their own
CPUs, and access logs and plugins are off. Connections stay open for the
whole run on every gateway (nginx and APISIX would otherwise close them
after 1000 requests). All gateways run at once and sit idle except the one
under load; each run measures them in a rotated order, so warming of the
host does not favour one gateway. It measures:

- concurrency scaling at 1, 16, 64, 128, 256, 512 and 1024 connections on
  4 gateway cores (`BENCH_CONNECTIONS`, `BENCH_SWEEP_CORES`);
- CPU scaling on 1, 2, 4 and 8 cores at 256 connections (`BENCH_CORES`,
  `BENCH_SWEEP_CONNECTIONS`), with RPS per allotted core;
- P50, P95, P99 and P99.9 latency (`bench/compare/latency.lua`);
- CPU time each container used, from its cgroup, giving RPS per core
  actually used and showing when the client or backend, not the gateway,
  was the bottleneck;
- svcforge allocations and bytes per request, from Go memstats of the
  running gateway.

Results go to `report.md`, `summary.csv` and `raw/` in a timestamped `/tmp`
directory. `BENCH_GATEWAYS`, `BENCH_DURATION`, `BENCH_RUNS`, `BENCH_PATH`
(for example `bytes/1024`) and `BENCH_METHOD=POST` narrow or change the
matrix. The 8-core step needs about 12 CPUs in the Docker VM for the
gateway, backend and client together; with fewer, lower `BENCH_CORES` or
move `BENCH_BACKEND_CPUSET` and `BENCH_CLIENT_CPUSET`. The report marks
points where the client or backend used more than 90% of its CPUs. `wrk`
waits for each response before sending the next request, so its
percentiles understate queueing delay; compare them across gateways rather
than reading them as absolute service levels. See the
[December 2026 comparison](bench/compare/results-2026-12-03.md), which
reruns the whole matrix on revision `fbf8cc1` after response and request
body streaming, and
[its predecessor](bench/compare/results-2026-12-02.md) for the 503s from
svcforge at 1024 connections that the pool wait fixed.

`bash bench/alloc.sh` reports B/op and allocs/op from Go benchmarks of the
HTTP proxy path (GET and POST, 15 B to 10 KiB) and of the gRPC proxy with
each plugin chain.

### Scenario benchmarks

The other scripts in `bench/compare` share the same containers, CPU layout
and gateway configurations:

| Script | Gateways | Measures |
| --- | --- | --- |
| `payload.sh` | all | 64 KiB, 256 KiB and 1 MiB GET responses and POST bodies (`BENCH_SIZES`) at 64 connections: RPS, MiB/s, latency, CPU, memory |
| `faults.sh` | all | upstream slower than the 1s timeout, connection dropped, body truncated, upstream down, recovery afterwards, slow requests sharing a route with fast ones, and 1024 connections against a 50ms upstream (backpressure) |
| `https.sh` | all | 15-byte responses at 64, 256 and 1024 connections and 64 KiB responses at 64, each with a plain HTTP and an HTTPS upstream: the cost of upstream TLS |
| `plugins.sh` | svcforge | 0, 5, 10, 20 and 50 pass-through plugins (`BENCH_PLUGIN_COUNTS`) and the five core plugins: throughput, latency, allocations |
| `stream.sh` | svcforge | WebSocket echo over a bidirectional gRPC stream (1 to 1024 connections) and server streams as SSE (1 to 256 clients) |
| `soak.sh` | all | steady load for `BENCH_SOAK` (default `30m`; use `2h` or `24h`): throughput and latency drift, memory slope, open files, processes and threads, and svcforge goroutines and heap |

Every gateway proxies `/api/fault/` with a 1-second upstream timeout and
`/api/down/` to a port nothing listens on, and `/api/https/` to the backend
over TLS (`BENCH_UPSTREAM=https` points `run.sh` there). Each gateway
verifies the backend's certificate, issued for `sfb-backend` by a CA the
scripts generate, and keeps upstream connections open; svcforge trusts the
CA through `SSL_CERT_FILE`. nginx and APISIX keep request
and response bodies up to 1 MiB in memory instead of temporary files.
Streaming is measured on svcforge only because the other gateways do not
bridge WebSocket or SSE to gRPC. Client-side TLS is not measured: the
gateway listens for plain HTTP/1.1 only. `bash bench/compare/p1.sh` runs
every scenario in turn (`BENCH_SOAKS` lists the soak durations, default
`30m 2h`). See the
[December 2026 P1 results](bench/compare/results-2026-12-03.md), measured
at `fbf8cc1` with a 30-minute soak, and
[the earlier P1 run](bench/compare/results-p1-2026-12-02.md) for the
before-streaming numbers.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
