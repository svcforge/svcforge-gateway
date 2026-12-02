#!/usr/bin/env python3
"""Summarize bench/compare/stream.sh output into report.md.

Usage: stream_report.py OUTPUT_DIR
"""

import json
import pathlib
import re
import sys


def read(path: pathlib.Path) -> dict:
    raw = path.read_text()
    stream = json.loads(re.search(r"^STREAM (\{.*\})$", raw, re.MULTILINE)[1])
    cpu = json.loads(re.search(r"^CPU (\{.*\})$", raw, re.MULTILINE)[1])
    seconds = stream["seconds"]
    return {
        **stream,
        "ops_per_s": stream["operations"] / seconds,
        "events_per_s": stream["events"] / seconds,
        "gateway_cores": cpu["gateway_usec"] / 1e6 / seconds,
        "backend_util": cpu["backend_usec"] / 1e6 / seconds / cpu["backend_cores"],
        "client_util": cpu["client_usec"] / 1e6 / seconds / cpu["client_cores"],
        "mem_mib": cpu["gateway_mem_bytes"] / 2**20,
    }


def ms(us: int) -> str:
    return f"{us / 1000:.2f}"


def notes(row: dict) -> str:
    flags = []
    if row["errors"]:
        flags.append(f"{row['errors']} errors: {row.get('first_error', '')[:60]}")
    if row["backend_util"] > 0.9:
        flags.append("backend-bound")
    if row["client_util"] > 0.9:
        flags.append("client-bound")
    return "; ".join(flags)


def main(directory: pathlib.Path) -> None:
    raw = directory / "raw"
    rows = {mode: sorted((read(p) for p in raw.glob(f"{mode}-c*.txt")), key=lambda r: r["conns"])
            for mode in ("ws", "sse")}
    out = ["## WebSocket ↔ bidi gRPC echo (64-byte frames)\n",
           "| connections | frames/s | RTT P50 ms | RTT P99 ms | RTT P99.9 ms | gateway CPU (cores) | frames/s per core | mem MiB | notes |",
           "|---|---|---|---|---|---|---|---|---|"]
    for r in rows["ws"]:
        out.append(f"| {r['conns']} | {r['ops_per_s']:,.0f} | {ms(r['p50_us'])} | {ms(r['p99_us'])} | {ms(r['p999_us'])} | "
                   f"{r['gateway_cores']:.2f} | {r['ops_per_s'] / max(r['gateway_cores'], 1e-9):,.0f} | {r['mem_mib']:.0f} | {notes(r)} |")
    out += ["", "## Server-streaming gRPC as SSE (100 events of 64 bytes per stream)\n",
            "| clients | streams/s | events/s | first event P50 ms | first event P99 ms | stream P50 ms | stream P99 ms | gateway CPU (cores) | mem MiB | notes |",
            "|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows["sse"]:
        out.append(f"| {r['conns']} | {r['ops_per_s']:,.0f} | {r['events_per_s']:,.0f} | {ms(r['first_event_p50_us'])} | "
                   f"{ms(r['first_event_p99_us'])} | {ms(r['p50_us'])} | {ms(r['p99_us'])} | {r['gateway_cores']:.2f} | "
                   f"{r['mem_mib']:.0f} | {notes(r)} |")
    report = "\n".join(out) + "\n"
    (directory / "report.md").write_text(report)
    print(report)


if __name__ == "__main__":
    main(pathlib.Path(sys.argv[1]))
