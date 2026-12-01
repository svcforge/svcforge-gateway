# svcforge-gateway

Service Forge's REST/JSON to gRPC gateway, extracted as an independent Go module.
The core `service-forge` module does not import this module. Applications may
compose the gateway with Service Forge's `app` runtime or run a gateway process
separately from their gRPC services.

## Local development

The ignored `go.work` in this checkout links the sibling `service-forge` source.
Run all gateway tests with:

```bash
go test ./gateway/...
```

`basic-service` is a minimal standalone gateway process. The `bench` directory
contains the benchmark backend and gateway examples.

## Use from Go

```go
import "github.com/svcforge/svcforge-gateway/gateway"

// Add gateway.New() to app.WithModules(...).
```

The gateway currently uses Service Forge configuration, lifecycle, error and
registry packages. The GitHub repository is private; users with access can
fetch it by setting `GOPRIVATE=github.com/svcforge/*` and configuring Git
credentials for GitHub.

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
targets, and pipelines requests: each route shares two upstream
connections, and concurrent requests are written and read in batches, which
cuts per-request socket system calls. Requests that wait for a
`100 Continue` response, and overflow beyond 64 in-flight requests per
connection, use a regular keep-alive connection pool. A request timeout
closes its connection. The client-to-gateway protocol is unaffected.

When a pipelined connection fails, every request on it that is still
waiting for a response fails with it. Bodyless GET, HEAD and OPTIONS
requests, and requests that were never written, are resent once on a new
connection. Other requests (POST, PUT, PATCH, DELETE, or any request with a
body) are not resent, because the upstream may already have processed
them: the client receives 503, or 504 after a timeout, and should retry
only if the operation is idempotent, for example by sending an idempotency
key.

Pipelining has two requirements. The upstream, and anything between it and
the gateway, must handle HTTP/1.1 pipelined requests correctly; common
servers such as Go `net/http`, fasthttp and nginx do. And because responses
on a connection return in order, a slow response delays the responses
queued behind it, so give HTTP routes a `timeout` and avoid routing slow or
long-polling endpoints through the gateway. The
[loopback comparison](bench/pipeline-results-2026-12-01.md) shows the
throughput gain for small and medium fixed responses and for POST requests. HTTP/2 upstreams
(h2c and ALPN `h2`) were measured and removed because they were slower on
this path; see the [h2c comparison](bench/http2-results-2026-11-30.md).

The gateway forwards the incoming path and query string. A path on the target
is prepended to the incoming path; for example, target
`https://example.com/v2` and request `/api/catalog/items?id=1` become
`https://example.com/v2/api/catalog/items?id=1`. Request bodies, end-to-end
headers, upstream status codes and response bodies are passed through. Global
and route-level gateway plugins apply to HTTP routes as they do to gRPC routes.

This first HTTP step handles ordinary finite HTTP requests. HTTP routes do not
yet support WebSocket upgrades, streaming responses, service discovery, retry,
circuit breaker, gRPC connection pool settings, or claim-to-metadata forwarding.

## Performance benchmarks

Run the [benchmark suite](bench/run.sh) from the repository root with
`bash bench/run.sh`. It builds the local gateway and upstream binaries, then
measures HTTP and gRPC routes with `wrk` at 32 and 128 connections. It includes
direct HTTP upstream and grpc-gateway reference scenarios, tests 15-byte,
1 KiB and 10 KiB HTTP responses, and repeats each measurement three times.
The script keeps raw `wrk` output and a CSV summary in a timestamped `/tmp`
directory. `BENCH_OUTPUT`, `BENCH_DURATION`, `BENCH_RUNS`, and
`BENCH_CONNECTIONS` can override defaults. `BENCH_SCENARIOS` accepts a
comma-separated list of scenario names for focused reruns. See the
[November 2026 results](bench/results-2026-11-30.md) for the full matrix and
measurement conditions.
The [HTTP CPU profile](bench/http-profile-2026-11-30.md) records the current
small-response bottleneck and focused optimization experiments.

For CPU profiling, the benchmark gateway accepts `-pprof-addr
127.0.0.1:6060`. While it is under load, capture a profile with
`curl -o cpu.pprof 'http://127.0.0.1:6060/debug/pprof/profile?seconds=10'`
and inspect it with `go tool pprof -top cpu.pprof`. Bind this diagnostic
endpoint only to loopback.
