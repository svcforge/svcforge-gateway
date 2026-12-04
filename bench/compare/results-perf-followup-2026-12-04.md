# Proxy performance follow-up, 2026-12-04

This follows [the benchmark rerun](results-2026-12-04.md). Comparisons use
`e2f6594` and the follow-up pool changes, with the same pinned core module.
Colima Linux arm64 on Apple M5 Pro; gateway on CPUs 0–3, backend 8–9,
client 10–11. The backend returns 15 bytes. Numbers are local, not
production capacity guarantees.

## Plain HTTP, 256 connections

Each point is a median of three 3-second wrk samples.

| Case | RPS | P99 ms | Errors |
|---|---:|---:|---:|
| e2f6594, single-variable diagnostic control | 294,190 | 4.17 | 0 |
| Response-header admission gate disabled, diagnostic only | 336,141 | 1.78 | 0 |
| e2f6594, pool A/B control | 296,192 | 4.21 | 0 |
| Pool fix | 294,112 | 4.30 | 0 |
| Pool fix, separately rerun | 297,462 | 4.37 | 0 |
| Pool fix, pipeline bypassed for this diagnostic | 295,769 | 4.50 | 0 |

The header gate accounts for most of the small-response throughput gap in
this workload: disabling it lets multiple requests be written before an
upstream response reveals whether the connection is held by SSE. The
diagnostic build is **not safe to ship**. CPU profiling of the safe build
shows about 63% of samples inside system calls; simply bypassing its
pipeline does not improve throughput. The pool fix does not recover the
plain-HTTP small-packet throughput gap.

## Upstream HTTPS, 1024 connections

A fixed-connection client recorded 0–2 s (downstream connections and
upstream pool start cold) and 4–9 s (same downstream sockets). Each variant
ran three times, alternating order. Values below are ranges across runs.
HTTP and dial errors were zero.

| Case | Cold P99 ms | Cold max ms | Steady P99 ms | Steady RPS |
|---|---:|---:|---:|---:|
| e2f6594 | 9.9–10.7 | 294.1–340.1 | 9.2–9.6 | 202,563–206,781 |
| Pool fix | 11.6–13.1 | 83.3–97.6 | 9.3–9.7 | 208,981–212,470 |
| Direct HTTPS, one control run | 8.0 | 165.4 | 7.7 | 315,826 |

The cold maximum improves; the aggregate cold P99 does not. Steady P99
is essentially unchanged. A separate wrk rerun with 1 s warmup and
three 2-second samples yielded 193,902 RPS / 9.19 ms P99 before, and
202,015 RPS / 8.93 ms P99 after, with zero errors. The earlier 137–165 ms
P99 did not recur in either build in this wrk rerun.

## Change

Bound pending dials in each pool as well as at the upstream origin.
Requests beyond the pool's active dial limit remain eligible for immediate
handoff of a working connection, instead of each committing to a fresh
TLS handshake. Reuse never takes a dial slot. Keep the SSE response-header
gate and the rule against replaying a non-idempotent request. Avoid updating
body read deadlines when the entire small response is already buffered.
