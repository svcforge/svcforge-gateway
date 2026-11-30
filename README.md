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
registry packages. A published `service-forge` version compatible with this
module is needed when building outside the local workspace. The external
module path is not available via `go get` until this repository is published.
