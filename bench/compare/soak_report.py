#!/usr/bin/env python3
"""Summarize bench/compare/soak.sh output into report.md.

Usage: soak_report.py OUTPUT_DIR

For each gateway it compares the first and last tenth of the run (after a
warm-up tenth is skipped for memory) and fits a line to memory over time, so
a slow leak shows up as a positive MiB/hour slope.
"""

import csv
import json
import pathlib
import statistics
import sys


def slope_per_hour(points: list[tuple[float, float]]) -> float:
    if len(points) < 3:
        return 0.0
    xs, ys = zip(*points)
    mean_x, mean_y = statistics.fmean(xs), statistics.fmean(ys)
    var = sum((x - mean_x) ** 2 for x in xs)
    return 0.0 if var == 0 else sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / var * 3600


def tenth(values: list, last: bool) -> list:
    n = max(1, len(values) // 10)
    return values[-n:] if last else values[:n]


def number(value: str) -> float | None:
    return float(value) if value not in ("", None) else None


def summarize(raw: pathlib.Path, name: str) -> dict:
    chunks = [json.loads(line) for line in (raw / f"{name}-chunks.jsonl").read_text().splitlines() if line]
    samples = list(csv.DictReader((raw / f"{name}-samples.csv").open()))
    for chunk in chunks:
        chunk["rps"] = chunk["requests"] / (chunk["duration_us"] / 1e6)
        # err_status counts responses with status >= 400.
        chunk["errors"] = sum(chunk[k] for k in ("err_status", "err_connect", "err_read", "err_write", "err_timeout"))
    steady = samples[max(1, len(samples) // 10):]
    mem = [(float(s["t"]), float(s["mem_bytes"]) / 2**20) for s in steady]
    row = {
        "gateway": name,
        "hours": chunks[-1]["t"] / 3600 + chunks[-1]["duration_us"] / 3.6e9 if chunks else 0,
        "requests": sum(c["requests"] for c in chunks),
        "errors": sum(c["errors"] for c in chunks),
        "rps_first": statistics.median(c["rps"] for c in tenth(chunks, False)),
        "rps_last": statistics.median(c["rps"] for c in tenth(chunks, True)),
        "p99_first": statistics.median(c["p99_us"] for c in tenth(chunks, False)) / 1000,
        "p99_last": statistics.median(c["p99_us"] for c in tenth(chunks, True)) / 1000,
        "p999_max": max(c["p999_us"] for c in chunks) / 1000,
        "mem_start": mem[0][1] if mem else 0,
        "mem_end": mem[-1][1] if mem else 0,
        "mem_max": max(m for _, m in mem) if mem else 0,
        "mem_slope": slope_per_hour(mem),
        "fds_start": int(steady[0]["fds"]) if steady else 0,
        "fds_end": int(steady[-1]["fds"]) if steady else 0,
        "pids_start": int(steady[0]["pids"]) if steady else 0,
        "pids_end": int(steady[-1]["pids"]) if steady else 0,
    }
    goroutines = [number(s["goroutines"]) for s in steady if number(s["goroutines"]) is not None]
    heap = [(float(s["t"]), number(s["heap_bytes"]) / 2**20) for s in steady if number(s["heap_bytes"]) is not None]
    if goroutines:
        row["goroutines"] = f"{goroutines[0]:.0f} → {goroutines[-1]:.0f} (max {max(goroutines):.0f})"
    if heap:
        row["heap"] = f"{heap[0][1]:.1f} → {heap[-1][1]:.1f} MiB ({slope_per_hour(heap):+.2f} MiB/h)"
    return row


def main(directory: pathlib.Path) -> None:
    raw = directory / "raw"
    names = sorted(p.name.removesuffix("-chunks.jsonl") for p in raw.glob("*-chunks.jsonl"))
    rows = [summarize(raw, name) for name in names]
    out = ["## Throughput and latency over time\n",
           "| gateway | hours | requests | errors | RPS first 10% | RPS last 10% | change | P99 first ms | P99 last ms | worst P99.9 ms |",
           "|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        out.append(f"| {r['gateway']} | {r['hours']:.2f} | {r['requests']:,} | {r['errors']:,} | {r['rps_first']:,.0f} | "
                   f"{r['rps_last']:,.0f} | {r['rps_last'] / r['rps_first'] - 1:+.1%} | {r['p99_first']:.2f} | "
                   f"{r['p99_last']:.2f} | {r['p999_max']:.2f} |")
    out += ["", "## Resources over time (first tenth skipped as warm-up)\n",
            "| gateway | memory MiB start → end (max) | memory slope MiB/h | open fds start → end | processes/threads start → end |",
            "|---|---|---|---|---|"]
    for r in rows:
        out.append(f"| {r['gateway']} | {r['mem_start']:.0f} → {r['mem_end']:.0f} ({r['mem_max']:.0f}) | {r['mem_slope']:+.2f} | "
                   f"{r['fds_start']} → {r['fds_end']} | {r['pids_start']} → {r['pids_end']} |")
    go_rows = [r for r in rows if "goroutines" in r]
    if go_rows:
        out += ["", "## svcforge runtime\n", "| gateway | goroutines | heap in use |", "|---|---|---|"]
        out += [f"| {r['gateway']} | {r['goroutines']} | {r.get('heap', '-')} |" for r in go_rows]
    report = "\n".join(out) + (
        "\n\nMemory is the container's cgroup memory.current (includes page cache). wrk runs in "
        "60-second chunks, so client connections are reopened every minute; leaks tied to "
        "connections held for hours are not covered.\n")
    (directory / "report.md").write_text(report)
    print(report)


if __name__ == "__main__":
    main(pathlib.Path(sys.argv[1]))
