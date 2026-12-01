# HTTP/1.1 vs h2c upstream — 2026-11-30

This focused comparison used the same Go `net/http` backend and the same
15-byte response for direct HTTP/1.1, gateway-to-upstream HTTP/1.1, and
gateway-to-upstream h2c. All processes ran on one Apple M5 Pro macOS host
over loopback. Gateway `GOMAXPROCS=4`, backend `GOMAXPROCS=8`, wrk 8 threads,
128 connections, 2-second warm-up, three 5-second measured runs. Each row
is the median of three runs; all runs had zero socket and HTTP errors.

| Scenario | RPS | P50 | P99 |
| --- | ---: | ---: | ---: |
| Direct HTTP/1.1 backend | 154,540 | 0.773 ms | 1.540 ms |
| Gateway, HTTP/1.1 upstream | 86,439 | 1.460 ms | 1.890 ms |
| Gateway, h2c upstream | 76,076 | 1.650 ms | 2.720 ms |

The raw wrk output and `summary.csv` are in
`/tmp/svcforge-gateway-h2c-compare-2026-11-30` on the test host. This
result does not show a throughput gain from h2c on this small-response,
local-loopback setup. HTTPS HTTP/2 negotiation and TLS costs were not part
of this comparison.
