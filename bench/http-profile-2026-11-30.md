# HTTP proxy CPU profile — 2026-11-30

The 15-byte HTTP route was measured on Apple M5 Pro / macOS arm64 with
`wrk -t8 -c128 -d18s`; the gateway used `GOMAXPROCS=4` and the backend used 8.
The gateway handled 89,136 requests/s with P99 1.75 ms during this profile.
The profile covered 10 seconds of the load interval. Raw profile and wrk
output are in `/tmp/svcforge-gateway-profile-2026-11-30` on the test host.

| CPU samples | Function | Main callers |
| ---: | --- | --- |
| 87.67% | `syscall.rawsyscalln` | socket writes and reads |
| 6.24% | `runtime.kevent` | network polling |
| 2.76% | `runtime.pthread_cond_wait` | runtime scheduling |

The call tree attributes about 15.50 CPU seconds to socket writes and 12.44
CPU seconds to reads. The extra client-to-gateway and gateway-to-upstream
connections dominate this small-response loopback scenario. This is a profile
of this macOS setup, not a general bound for Linux or a remote backend.

Two code-path experiments did not produce a repeatable RPS gain:

| Change | 128-connection, 15-byte RPS | Result |
| --- | ---: | --- |
| Original gateway, three-run median | 89,584 | Reference |
| Fixed-target `fasthttp.HostClient`, three-run median | 89,526 | No measured gain; reverted |
| Transfer upstream response body without a second copy, three-run median | 89,331 | No measured RPS gain; retained to reduce response copies |
| Gateway `GOMAXPROCS=8`, three-run median | 78,176 | Lower throughput; default remains 4 |

These runs were performed sequentially, so small differences may reflect
machine load. A larger protocol change such as upstream HTTP pipelining would
need explicit compatibility and latency testing with representative backends
before becoming a general gateway default.
