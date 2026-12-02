#!/usr/bin/env python3
"""Summarize bench/compare/faults.sh output into report.md.

Usage: fault_report.py OUTPUT_DIR
"""

import json
import pathlib
import re
import sys

FAULTS = [
    ("timeout", "Upstream slower than the 1s timeout (answers after 3s)"),
    ("drop", "Upstream closes the connection without a response"),
    ("truncate", "Upstream sends 7 of 1000 promised body bytes"),
    ("down", "Nothing listens on the upstream port"),
    ("recovery", "Normal traffic right after the faults"),
]
BACKPRESSURE_IDEAL_RPS = 1024 / 0.050


def bench(path: pathlib.Path) -> dict | None:
    if not path.exists():
        return None
    match = re.search(r"^BENCH (\{.*\})$", path.read_text(), re.MULTILINE)
    if not match:
        return None
    data = json.loads(match[1])
    data["rps"] = data["requests"] / (data["duration_us"] / 1e6)
    data["socket_errors"] = sum(data[k] for k in ("err_connect", "err_read", "err_write", "err_timeout"))
    return data


def statuses(data: dict) -> str:
    parts = [f"{code}×{n:,}" for code, n in sorted(data.get("statuses", {}).items())]
    if data["socket_errors"]:
        parts.append(f"socket errors×{data['socket_errors']:,}")
    return ", ".join(parts) or "-"


def ms(us: int) -> str:
    return f"{us / 1000:,.1f}" if us >= 10000 else f"{us / 1000:.2f}"


def table(headers: list[str], rows: list[list[str]]) -> str:
    return "\n".join(["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
                     + ["| " + " | ".join(r) + " |" for r in rows])


def main(directory: pathlib.Path) -> None:
    raw = directory / "raw"
    names = sorted(p.name.removesuffix("-timeout.txt") for p in raw.glob("*-timeout.txt"))
    out = []
    for scenario, title in FAULTS:
        rows = []
        for name in names:
            data = bench(raw / f"{name}-{scenario}.txt")
            if data:
                rows.append([name, statuses(data), f"{data['rps']:,.0f}", ms(data["p50_us"]), ms(data["p99_us"]), ms(data["max_us"])])
        out += [f"## {title} ({scenario})\n", table(["gateway", "responses", "RPS", "P50 ms", "P99 ms", "max ms"], rows), ""]

    rows = []
    for name in names:
        alone, mixed, slow = (bench(raw / f"{name}-hol-{kind}.txt") for kind in ("alone", "mixed", "slow"))
        if alone and mixed:
            rows.append([name, f"{alone['rps']:,.0f}", ms(alone["p50_us"]), ms(alone["p99_us"]),
                         f"{mixed['rps']:,.0f}", ms(mixed["p50_us"]), ms(mixed["p99_us"]), ms(mixed["max_us"]),
                         f"{slow['requests']:,}" if slow else "-"])
    out += ["## Head-of-line blocking: fast requests alone vs. with slow requests on the same route\n",
            "64 connections send fast requests; in the mixed run 32 more connections send requests "
            "the upstream answers after 200ms, through the same route.\n",
            table(["gateway", "alone RPS", "alone P50", "alone P99", "mixed RPS", "mixed P50", "mixed P99",
                   "mixed max", "slow requests done"], rows), ""]

    rows = []
    for name in names:
        data = bench(raw / f"{name}-backpressure.txt")
        mem = raw / f"{name}-backpressure.mem"
        peak = max((int(v) for v in mem.read_text().split()), default=0) / 2**20 if mem.exists() else 0
        if data:
            rows.append([name, f"{data['rps']:,.0f}", f"{data['rps'] / BACKPRESSURE_IDEAL_RPS:.0%}",
                         ms(data["p50_us"]), ms(data["p99_us"]), ms(data["max_us"]), statuses(data), f"{peak:,.0f}"])
    out += ["## Backpressure: 1024 connections, every request takes 50ms upstream\n",
            f"A gateway that forwards all 1024 requests concurrently reaches {BACKPRESSURE_IDEAL_RPS:,.0f} RPS "
            "at about 50ms latency.\n",
            table(["gateway", "RPS", "of ideal", "P50 ms", "P99 ms", "max ms", "responses", "peak mem MiB"], rows), ""]

    out += ["## Notes\n",
            "- The 1s timeout covers different spans: the whole request on Envoy and svcforge, each "
            "read on nginx and APISIX, and the response headers on Traefik. They agree for an "
            "upstream that sends nothing for 3s, as here.",
            "- Retries differ, so drop, truncate and down are not like-for-like in upstream load: "
            "svcforge resends a failed idempotent pipelined request once on a new connection, nginx "
            "retries only when a reused keep-alive connection fails, and Envoy, Traefik and APISIX "
            "do not retry by default.",
            "- For truncate, nginx, Envoy, Traefik and APISIX have already sent the 200 headers when "
            "the body breaks, so they close the client connection (counted as socket errors); "
            "svcforge buffers the response and answers 503.",
            "- Status counts come from wrk's per-response Lua hook, which lowers wrk's own ceiling; "
            "compare RPS in these tables only between gateways.", ""]
    report = "\n".join(out)
    (directory / "report.md").write_text(report)
    print(report)


if __name__ == "__main__":
    main(pathlib.Path(sys.argv[1]))
