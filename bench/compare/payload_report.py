#!/usr/bin/env python3
"""Merge the per-scenario summary.csv files written by payload.sh.

Usage: payload_report.py OUTPUT_DIR   (expects OUTPUT_DIR/{get,post}-SIZE/)
"""

import csv
import pathlib
import re
import sys


def size_label(size: int) -> str:
    return f"{size // 1048576} MiB" if size >= 1048576 else f"{size // 1024} KiB"


def main(directory: pathlib.Path) -> None:
    sections = []
    scenarios = []
    for scenario in directory.iterdir():
        match = re.fullmatch(r"(get|post)-(\d+)", scenario.name)
        if match and (scenario / "summary.csv").exists():
            scenarios.append((match[1].upper(), int(match[2]), scenario / "summary.csv"))
    for method, size, summary in sorted(scenarios):
        rows = list(csv.DictReader(summary.open()))
        lines = [f"## {method} {size_label(size)} ({'response' if method == 'GET' else 'request'} body)\n",
                 "| gateway | RPS | MiB/s | P50 ms | P99 ms | P99.9 ms | CPU used | mem MiB | peak mem MiB | error % | notes |",
                 "|---|---|---|---|---|---|---|---|---|---|---|"]
        for row in sorted(rows, key=lambda r: -float(r["rps"])):
            rps = float(row["rps"])
            lines.append(
                f"| {row['gateway']} | {rps:,.0f} | {rps * size / 2**20:,.0f} | {float(row['p50_ms']):.2f} | "
                f"{float(row['p99_ms']):.2f} | {float(row['p999_ms']):.2f} | {float(row['cpu_used']):.2f} | "
                f"{float(row['mem_mib']):.0f} | {float(row['mem_peak_mib']):.0f} | {float(row['error_pct']):.3f} | {row['notes']} |")
        sections.append("\n".join(lines))
    if not sections:
        raise SystemExit(f"no payload scenarios in {directory}")
    report = "\n\n".join(sections) + (
        "\n\nMiB/s counts the payload only. CPU used is in cores. Peak memory is the "
        "container's cgroup high-water mark since it started.\n")
    (directory / "report.md").write_text(report)
    print(report)


if __name__ == "__main__":
    main(pathlib.Path(sys.argv[1]))
