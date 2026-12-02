#!/usr/bin/env python3
"""Compare plain HTTP and HTTPS upstreams from the run.sh summaries written
by https.sh.

Usage: https_report.py OUTPUT_DIR   (expects OUTPUT_DIR/{http,https}-LABEL/)
"""

import csv
import pathlib
import sys


def rows(summary: pathlib.Path) -> dict:
    return {(r["gateway"], int(r["connections"])): r for r in csv.DictReader(summary.open())}


def title(label: str) -> str:
    if label == "health":
        return "15-byte responses"
    size = int(label.removeprefix("bytes-"))
    return f"{size // 1024} KiB responses" if size < 1048576 else f"{size // 1048576} MiB responses"


def main(directory: pathlib.Path) -> None:
    labels = sorted({d.name.removeprefix("https-") for d in directory.glob("https-*") if d.is_dir()},
                    key=lambda l: (l != "health", l))
    sections = []
    for label in labels:
        plain_file = directory / f"http-{label}" / "summary.csv"
        tls_file = directory / f"https-{label}" / "summary.csv"
        if not (plain_file.exists() and tls_file.exists()):
            continue
        plain, tls = rows(plain_file), rows(tls_file)
        lines = [f"## {title(label)}: HTTP vs. HTTPS upstream\n",
                 "| gateway | connections | HTTP RPS | HTTPS RPS | change | HTTP P99 ms | HTTPS P99 ms "
                 "| HTTPS CPU used | HTTPS RPS/core used | HTTPS mem MiB | HTTPS error % | notes |",
                 "|---|---|---|---|---|---|---|---|---|---|---|---|"]
        keys = sorted(tls, key=lambda k: (k[1], -float(tls[k]["rps"])))
        for key in keys:
            t, p = tls[key], plain.get(key)
            p_rps = float(p["rps"]) if p else 0.0
            t_rps = float(t["rps"])
            change = f"{(t_rps / p_rps - 1) * 100:+.1f}%" if p_rps else "n/a"
            p99 = f"{float(p['p99_ms']):.2f}" if p else "n/a"
            lines.append(
                f"| {key[0]} | {key[1]} | {p_rps:,.0f} | {t_rps:,.0f} | {change} | {p99} | "
                f"{float(t['p99_ms']):.2f} | {float(t['cpu_used']):.2f} | {float(t['rps_per_core_used']):,.0f} | "
                f"{float(t['mem_mib']):.0f} | {float(t['error_pct']):.3f} | {t['notes']} |")
        sections.append("\n".join(lines))
    if not sections:
        raise SystemExit(f"no http/https result pairs in {directory}")
    report = "\n\n".join(sections) + (
        "\n\nThe direct row is the client talking to the backend itself, over TLS in the HTTPS "
        "column, so it also pays for client-side TLS. CPU used is in cores. Notes mark points "
        "where the client or backend used more than 90% of its CPUs.\n")
    (directory / "report.md").write_text(report)
    print(report)


if __name__ == "__main__":
    main(pathlib.Path(sys.argv[1]))
