# Contributing

Use Go 1.25 or newer. Keep fixes small, and add a regression test for
changes to request framing, timeouts, or connection reuse.

```bash
go test ./...
go test -race ./gateway/...
```

See [Testing](docs/testing.md) for the real-socket SSE/JSON tests, Linux
mixed load, and reproducible performance comparisons. For performance
changes, record the revision, environment, workload, errors and tail
latency. Compare builds under the same conditions.

Use the [credential-free build check](scripts/check-public-build.sh)
when preparing a release. The [release checklist](docs/open-source-release.md)
tracks the additional steps before public distribution.
