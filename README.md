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
