# HTTP pipelined upstream — 2026-12-01

This run compares the regular HTTP upstream pool with the
`http+pipeline://` upstream client, alongside the gRPC proxy. After this
run, pipelining became the default for `http://` and `https://` targets
and the `http+pipeline://` scheme was removed. It used
Apple M5 Pro, macOS arm64, Go 1.27.4 and wrk 4.2.0 on one host over
loopback. Gateway `GOMAXPROCS=4`, backend `GOMAXPROCS=8`, 8 wrk threads,
2-second warm-up, three 5-second measured runs; each entry is the median.
The backend is the fasthttp server in `bench/httpbackend`. The five-plugin
(`core`) profile is the same as in [the 2026-11-30 run](results-2026-11-30.md).

## Why pipelining helps here

The [CPU profile](http-profile-2026-11-30.md) of the regular HTTP route
spent about 88% of samples in socket system calls. The gRPC route avoids
most of that cost on the upstream side because HTTP/2 multiplexes many
requests over few connections and batches frames per write. The pipelined
client does the same for HTTP/1.1: concurrent callers append serialized
requests to a shared per-connection buffer, one caller writes the whole
batch, and one reader per connection parses several responses per read.

## 128 connections

| Scenario | RPS | P50 | P99 |
| --- | ---: | ---: | ---: |
| gRPC via svcforge, no plugins | 129,381 | 0.920 ms | 1.680 ms |
| gRPC via svcforge, five plugins | 121,858 | 0.970 ms | 1.940 ms |
| HTTP direct, 15 B | 159,301 | 0.753 ms | 0.950 ms |
| HTTP pool, 15 B | 90,910 | 1.390 ms | 1.670 ms |
| **HTTP pipeline, 15 B** | **123,134** | 1.020 ms | 1.250 ms |
| **HTTP pipeline, 15 B, five plugins** | **120,072** | 1.050 ms | 1.380 ms |
| HTTP pool, 1 KiB | 90,776 | 1.390 ms | 1.840 ms |
| **HTTP pipeline, 1 KiB** | **120,326** | 1.040 ms | 1.460 ms |
| HTTP pool, 10 KiB | 67,404 | 1.850 ms | 2.880 ms |
| **HTTP pipeline, 10 KiB** | **86,605** | 1.430 ms | 2.220 ms |

## 32 connections

| Scenario | RPS | P50 | P99 |
| --- | ---: | ---: | ---: |
| gRPC via svcforge, no plugins | 102,393 | 0.277 ms | 0.652 ms |
| HTTP pool, 15 B | 90,132 | 0.343 ms | 0.522 ms |
| **HTTP pipeline, 15 B** | **118,480** | 0.259 ms | 0.382 ms |
| **HTTP pipeline, 15 B, five plugins** | **114,421** | 0.268 ms | 0.423 ms |
| HTTP pool, 1 KiB | 89,461 | 0.345 ms | 0.574 ms |
| **HTTP pipeline, 1 KiB** | **115,864** | 0.263 ms | 0.453 ms |
| HTTP pool, 10 KiB | 67,844 | 0.444 ms | 0.950 ms |
| **HTTP pipeline, 10 KiB** | **81,833** | 0.357 ms | 0.758 ms |

All pipelined runs had zero socket and HTTP errors. One regular-pool run
(1 KiB, 32 connections, run 2) recorded a single wrk timeout and no HTTP
errors; that path's request handling did not change apart from reusing body
buffers, and the cause was not investigated further.

## POST requests

POST requests were measured separately with a wrk Lua script sending a
64-byte JSON body; the backend returns the same 15-byte response. A check
run against a GET-only route returned 405 for every request, confirming the
script sends POST. The bench gateway's HTTP route accepts every method.
Three-run medians, 15-byte response, zero errors in every run:

| Scenario | 32 conn RPS | P99 | 128 conn RPS | P99 |
| --- | ---: | ---: | ---: | ---: |
| Direct backend, POST | 155,044 | 0.303 ms | 159,667 | 0.950 ms |
| gRPC via svcforge, no plugins | 102,365 | 0.654 ms | 125,470 | 1.750 ms |
| HTTP GET via svcforge, pipelined | 118,305 | 0.384 ms | 123,484 | 1.250 ms |
| HTTP POST via svcforge, regular pool | 90,073 | 0.522 ms | 90,931 | 1.670 ms |
| **HTTP POST via svcforge, pipelined** | **118,412** | 0.384 ms | **122,909** | 1.250 ms |
| **HTTP POST via svcforge, pipelined, five plugins** | **114,291** | 0.423 ms | **119,713** | 1.380 ms |

The regular-pool POST row was measured before requests with bodies were
pipelined. Pipelined POST requests are not resent when their connection
fails after they were written; see the README.

## Upstream connection count

Fewer upstream connections give larger batches. 128 client connections,
three-run medians:

| Pipelined connections | 15 B RPS | 10 KiB RPS |
| ---: | ---: | ---: |
| 1 | 122,197 | 84,209 |
| 2 (default) | 122,861 | 86,779 |
| 4 | 112,870 | 78,353 |
| 8 | 104,823 | 74,889 |

## Limits of this result

These are finite requests to a fixed-response fasthttp backend over
loopback, with small request bodies only for POST. They do not measure slow
or variable-latency backends, where head-of-line blocking on a pipelined
connection raises tail latency, backends behind proxies that mishandle
pipelining, large request bodies, TLS, or Linux. Raw output is in
`/tmp/sfgw-final` (GET) and `/tmp/sfgw-post2`, `/tmp/sfgw-post3` (POST) on
the test host. `bash bench/run.sh` reproduces the GET rows; the POST rows
used ad hoc wrk runs with the Lua script described above.
