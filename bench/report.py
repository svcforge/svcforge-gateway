#!/usr/bin/env python3
"""Summarize wrk runs emitted by bench/run.sh without discarding raw results."""

import csv
import pathlib
import re
import statistics
import sys


def latency_ms(value: str) -> float:
    match = re.fullmatch(r"([\d.]+)(us|ms|s)", value)
    if not match:
        raise ValueError(f"unexpected latency: {value}")
    return float(match.group(1)) * {"us": 0.001, "ms": 1.0, "s": 1000.0}[match.group(2)]


def read_run(path: pathlib.Path) -> dict:
    raw = path.read_text()
    rps = re.search(r"Requests/sec:\s*([\d.]+)", raw)
    p50 = re.search(r"^\s*50%\s+(\S+)", raw, re.MULTILINE)
    p99 = re.search(r"^\s*99%\s+(\S+)", raw, re.MULTILINE)
    if not (rps and p50 and p99):
        raise ValueError(f"incomplete wrk output: {path}")
    non_success = re.search(r"Non-2xx or 3xx responses:\s*(\d+)", raw)
    socket = re.search(r"Socket errors: connect (\d+), read (\d+), write (\d+), timeout (\d+)", raw)
    return {
        "rps": float(rps.group(1)),
        "p50_ms": latency_ms(p50.group(1)),
        "p99_ms": latency_ms(p99.group(1)),
        "errors": (int(non_success.group(1)) if non_success else 0)
        + (sum(map(int, socket.groups())) if socket else 0),
    }


def main(directory: pathlib.Path) -> None:
    groups: dict[tuple[str, int], list[dict]] = {}
    for path in directory.glob("*-c*-r*.txt"):
        match = re.fullmatch(r"(.+)-c(\d+)-r\d+\.txt", path.name)
        if match:
            groups.setdefault((match.group(1), int(match.group(2))), []).append(read_run(path))
    if not groups:
        raise SystemExit(f"no measured runs in {directory}")
    rows = []
    for (scenario, connections), runs in sorted(groups.items(), key=lambda item: (item[0][1], item[0][0])):
        rows.append({
            "scenario": scenario,
            "connections": connections,
            "runs": len(runs),
            "rps_median": round(statistics.median(row["rps"] for row in runs), 2),
            "p50_ms_median": round(statistics.median(row["p50_ms"] for row in runs), 3),
            "p99_ms_median": round(statistics.median(row["p99_ms"] for row in runs), 3),
            "errors_total": sum(row["errors"] for row in runs),
        })
    with (directory / "summary.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"{'scenario':<25} {'conn':>5} {'RPS':>10} {'P50 ms':>9} {'P99 ms':>9} {'errors':>7}")
    for row in rows:
        print(f"{row['scenario']:<25} {row['connections']:>5} {row['rps_median']:>10.0f} "
              f"{row['p50_ms_median']:>9.3f} {row['p99_ms_median']:>9.3f} {row['errors_total']:>7}")


if __name__ == "__main__":
    main(pathlib.Path(sys.argv[1]))
