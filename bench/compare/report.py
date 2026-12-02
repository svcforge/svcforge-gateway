#!/usr/bin/env python3
"""Summarize bench/compare/run.sh output into summary.csv and report.md.

Usage: report.py OUTPUT_DIR SWEEP_CORES SWEEP_CONNECTIONS
"""

import csv
import json
import pathlib
import re
import statistics
import sys

RUN_FILE = re.compile(r"(?P<name>.+)-n(?P<cores>\d+)-c(?P<conn>\d+)-r\d+\.txt")
SATURATED = 0.9


def tagged_json(raw: str, tag: str, path: pathlib.Path) -> dict:
    match = re.search(rf"^{tag} (\{{.*\}})$", raw, re.MULTILINE)
    if not match:
        raise ValueError(f"no {tag} line in {path}")
    return json.loads(match.group(1))


def read_run(path: pathlib.Path) -> dict:
    raw = path.read_text()
    wrk, cpu = tagged_json(raw, "BENCH", path), tagged_json(raw, "CPU", path)
    seconds = wrk["duration_us"] / 1e6
    rps = wrk["requests"] / seconds
    used = cpu["gateway_usec"] / wrk["duration_us"]
    row = {
        "rps": rps,
        "requests": wrk["requests"],
        "p50_ms": wrk["p50_us"] / 1000,
        "p95_ms": wrk["p95_us"] / 1000,
        "p99_ms": wrk["p99_us"] / 1000,
        "p999_ms": wrk["p999_us"] / 1000,
        "max_ms": wrk["max_us"] / 1000,
        "errors": sum(v for k, v in wrk.items() if k.startswith("err_")),
        "cpu_used": used,
        "rps_per_core_used": rps / used if used else 0.0,
        "backend_util": cpu["backend_usec"] / wrk["duration_us"] / cpu["backend_cores"],
        "client_util": cpu["client_usec"] / wrk["duration_us"] / cpu["client_cores"],
        "mem_mib": cpu.get("gateway_mem_bytes", 0) / 2**20,
        "mem_peak_mib": cpu.get("gateway_mem_peak_bytes", 0) / 2**20,
    }
    before, after = path.with_name(path.name + ".vars0.json"), path.with_name(path.name + ".vars1.json")
    if before.exists() and after.exists():
        m0, m1 = json.loads(before.read_text())["memstats"], json.loads(after.read_text())["memstats"]
        row["allocs_per_req"] = (m1["Mallocs"] - m0["Mallocs"]) / wrk["requests"]
        row["bytes_per_req"] = (m1["TotalAlloc"] - m0["TotalAlloc"]) / wrk["requests"]
        row["gc_per_s"] = (m1["NumGC"] - m0["NumGC"]) / seconds
    return row


def summarize(directory: pathlib.Path) -> list[dict]:
    groups: dict[tuple[str, int, int], list[dict]] = {}
    for path in (directory / "raw").glob("*-r*.txt"):
        match = RUN_FILE.fullmatch(path.name)
        if match:
            key = (match["name"], int(match["cores"]), int(match["conn"]))
            groups.setdefault(key, []).append(read_run(path))
    if not groups:
        raise SystemExit(f"no measured runs in {directory}/raw")
    rows = []
    for (name, cores, conn), runs in sorted(groups.items()):
        row = {"gateway": name, "cores": cores, "connections": conn, "runs": len(runs)}
        for metric in runs[0]:
            values = [r[metric] for r in runs]
            row[metric] = sum(values) if metric in ("errors", "requests") else statistics.median(values)
        row["rps_min"] = min(r["rps"] for r in runs)
        row["rps_max"] = max(r["rps"] for r in runs)
        row["error_pct"] = 100 * row["errors"] / max(row["requests"] + row["errors"], 1)
        row["rps_per_core"] = row["rps"] / cores if cores else None
        notes = []
        if row["errors"]:
            notes.append("errors")
        if row["client_util"] > SATURATED:
            notes.append("client-bound")
        if row["backend_util"] > SATURATED:
            notes.append("backend-bound")
        row["notes"] = " ".join(notes)
        rows.append(row)
    return rows


def natural(name: str) -> list:
    """Sort key putting svcforge-p5 before svcforge-p10."""
    return [int(part) if part.isdigit() else part for part in re.split(r"(\d+)", name)]


def fmt(value, digits=0) -> str:
    if value is None:
        return "-"
    return f"{value:,.{digits}f}"


def table(headers: list[str], body: list[list[str]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(cells) + " |" for cells in body]
    return "\n".join(lines)


def render(rows: list[dict], sweep_cores: int, sweep_conn: int) -> str:
    index = {(r["gateway"], r["cores"], r["connections"]): r for r in rows}
    names = sorted({r["gateway"] for r in rows if r["gateway"] != "direct"}, key=natural)
    has_direct = any(r["gateway"] == "direct" for r in rows)
    out = []

    def cell(name, cores, conn, metric, digits):
        row = index.get((name, 0 if name == "direct" else cores, conn))
        if not row:
            return "-"
        flag = " ⚠" if row["notes"] else ""
        return fmt(row[metric], digits) + flag

    conns = sorted({r["connections"] for r in rows if r["cores"] in (0, sweep_cores)})
    cols = (["direct"] if has_direct else []) + names
    for title, metric, digits in [("RPS", "rps", 0), ("P99 ms", "p99_ms", 2)]:
        out.append(f"## Concurrency scaling: {title} ({sweep_cores} gateway cores)\n")
        out.append(table(["connections"] + cols,
                         [[str(c)] + [cell(n, sweep_cores, c, metric, digits) for n in cols] for c in conns]))
        out.append("")

    cores = sorted({r["cores"] for r in rows if r["connections"] == sweep_conn and r["cores"]})
    out.append(f"## CPU scaling ({sweep_conn} connections)\n")
    out.append(table(["cores"] + [f"{n} RPS" for n in names] + [f"{n} RPS/core" for n in names],
                     [[str(c)] + [cell(n, c, sweep_conn, "rps", 0) for n in names]
                      + [cell(n, c, sweep_conn, "rps_per_core", 0) for n in names] for c in cores]))
    out.append("")

    point = [index[(n, sweep_cores, sweep_conn)] for n in names if (n, sweep_cores, sweep_conn) in index]
    out.append(f"## Tail latency and CPU efficiency ({sweep_cores} cores, {sweep_conn} connections)\n")
    out.append(table(
        ["gateway", "RPS", "RPS min-max", "P50 ms", "P95 ms", "P99 ms", "P99.9 ms", "max ms", "CPU used (cores)",
         "RPS/core used", "mem MiB", "backend util", "client util", "error %", "notes"],
        [[r["gateway"], fmt(r["rps"]), f"{fmt(r['rps_min'])}-{fmt(r['rps_max'])}", fmt(r["p50_ms"], 3), fmt(r["p95_ms"], 3), fmt(r["p99_ms"], 3),
          fmt(r["p999_ms"], 3), fmt(r["max_ms"], 1), fmt(r["cpu_used"], 2), fmt(r["rps_per_core_used"]),
          fmt(r["mem_mib"], 1), f"{r['backend_util']:.0%}", f"{r['client_util']:.0%}", fmt(r["error_pct"], 3), r["notes"]] for r in point]))
    out.append("")

    alloc = sorted((r for r in rows if "allocs_per_req" in r), key=lambda r: (natural(r["gateway"]), r["cores"], r["connections"]))
    if alloc:
        out.append("## svcforge allocations per request (Go memstats, whole process)\n")
        out.append(table(["gateway", "cores", "connections", "allocs/req", "B/req", "GC/s"],
                         [[r["gateway"], str(r["cores"]), str(r["connections"]), fmt(r["allocs_per_req"], 1),
                           fmt(r["bytes_per_req"]), fmt(r["gc_per_s"], 1)] for r in alloc]))
        out.append("")

    out.append("Each value is the median of the runs for that metric on its own, so one row's "
               "RPS and P99 can come from different runs.")
    out.append("")
    out.append("⚠ marks a point with errors or a saturated client/backend "
               f"(>{SATURATED:.0%} of its CPUs); its gateway numbers are a lower bound.")
    return "\n".join(out) + "\n"


def main() -> None:
    directory, sweep_cores, sweep_conn = pathlib.Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
    rows = summarize(directory)
    fields = list(dict.fromkeys(k for r in rows for k in r))
    with (directory / "summary.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    report = render(rows, sweep_cores, sweep_conn)
    (directory / "report.md").write_text(report)
    print(report)


if __name__ == "__main__":
    main()
