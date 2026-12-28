#!/usr/bin/env python3
"""Print the result tables as Markdown. Usage: report.py [RESULTS_DIR]"""

import glob
import json
import os
import re
import shutil
import statistics
import subprocess
import sys

RESULTS = (
    sys.argv[1]
    if len(sys.argv) > 1
    else os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
)
SETUPS = ("m3", "d3")


def load(series, case, setup):
    """Every run of a case: the push latencies in the 2-minute query window, and the summary."""
    runs = []
    for path in sorted(glob.glob(f"{RESULTS}/{series}/{case}-{setup}-?.summary.json")):
        with open(path) as f:
            summary = json.load(f)
        with open(path.replace(".summary", "")) as f:
            raw = json.load(f)
        start = raw["query_start"]
        window = [
            (p["t"] - start, p["ms"])
            for p in raw["pushes"]
            if start <= p["t"] < start + raw["query_dur"]
        ]
        runs.append((window, summary))
    return runs


def percentile(numbers, p):
    ordered = sorted(numbers)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def median_range(numbers):
    return f"{statistics.median(numbers):.0f} ({min(numbers):.0f}–{max(numbers):.0f})"


def latency_table(rows):
    print(
        "| Case | Runs per setup | p99, 3 replicas | p99, Distributed "
        "| p95, 3 replicas | p95, Distributed |"
    )
    print("|---|---|---|---|---|---|")
    for series, case, label in rows:
        runs = [load(series, case, setup) for setup in SETUPS]
        cells = [
            median_range([percentile([ms for _, ms in window], p) for window, _ in setup])
            for p in (0.99, 0.95)
            for setup in runs
        ]
        print(f"| {label} (`{case}`) | {len(runs[0])} | {' | '.join(cells)} |")


def stall_table(rows):
    print("| Case | Setup | Pushes over 400 ms, by run | When, s after the window starts |")
    print("|---|---|---|---|")
    for series, case, label in rows:
        for setup in SETUPS:
            runs = load(series, case, setup)
            slow = [[round(t) for t, ms in window if ms > 400] for window, _ in runs]
            times = sorted({t for run in slow for t in run})
            print(
                f"| {label} (`{case}`) | {setup} | {', '.join(str(len(run)) for run in slow)} | "
                f"{', '.join(map(str, times)) or '-'} |"
            )


def seconds(text):
    number, unit = re.match(r"([\d.]+)(ms|s)", text).groups()
    return float(number) / (1000 if unit == "ms" else 1)


def profile_table():
    print("| Setup | Quiet, CPU s | Stall, CPU s | Added by cutting and compressing blocks |")
    print("|---|---|---|---|")
    for setup in SETUPS:
        totals, cuts = {}, {}
        for path in glob.glob(f"{RESULTS}/mechanism/PF-{setup}-1.*.pprof"):
            kind = "stall" if ".stall" in path else "quiet"
            text = subprocess.run(
                ["go", "tool", "pprof", "-top", "-cum", "-nodecount=0", path],
                capture_output=True,
                text=True,
                check=True,
            ).stdout
            totals.setdefault(kind, []).append(
                seconds(re.search(r"Total samples = (\S+)", text)[1])
            )
            cuts.setdefault(kind, []).append(
                seconds(re.search(r"(\S+)\s+\S+\s+\S+MemChunk\)\.cut$", text, re.M)[1])
            )
        total = {kind: statistics.mean(numbers) for kind, numbers in totals.items()}
        cut = {kind: statistics.mean(numbers) for kind, numbers in cuts.items()}
        share = (cut["stall"] - cut["quiet"]) / (total["stall"] - total["quiet"])
        print(f"| {setup} | {total['quiet']:.2f} | {total['stall']:.2f} | {share:.0%} |")


def check_line():
    sent = missing = failed = runs = 0
    for series in ("main", "control", "mechanism", "unequal"):
        for path in glob.glob(f"{RESULTS}/{series}/*.summary.json"):
            with open(path) as f:
                summary = json.load(f)
            runs += 1
            sent += summary["verify"]["sent"]
            missing += summary["verify"]["missing"]
            failed += summary["queries_failed"] + summary["mixed"]["push_fail"]
    print(
        f"{runs} runs: {sent:,} line IDs expected in the read-back, "
        f"{missing} missing, {failed} failed requests"
    )


def main():
    print("### Push latency during the 2-minute window, ms, median (range)\n")
    latency_table(
        [
            ("control", "ON", "Fresh start, no queries"),
            ("main", "OB15", "Fresh start, 15 queries/min over recent data"),
            ("control", "PN", "Old data loaded, restart, no queries"),
            ("control", "PR15", "Old data loaded, restart, 15 queries/min over recent data"),
            ("main", "OH15", "Old data loaded, restart, 15 queries/min over old data"),
            ("main", "OH30", "Old data loaded, restart, 30 queries/min over old data"),
            ("mechanism", "UN", "Fresh start, no queries, unequal stream rates"),
            ("mechanism", "B128", "Fresh start, no queries, 128 KiB blocks"),
            (
                "unequal",
                "UH15",
                "Old data loaded, restart, 15 queries/min over old data, unequal stream rates",
            ),
            (
                "unequal",
                "UR15",
                "Old data loaded, restart, 15 queries/min over recent data, unequal stream rates",
            ),
        ]
    )
    print("\n### Stalls without queries\n")
    stall_table(
        [
            ("control", "ON", "Equal stream rates, 256 KiB blocks"),
            ("mechanism", "UN", "Unequal stream rates, 256 KiB blocks"),
            ("mechanism", "B128", "Equal stream rates, 128 KiB blocks"),
        ]
    )
    if shutil.which("go"):
        print("\n### CPU profiles of 6 s, mean of 3 nodes and 2 profiles\n")
        profile_table()
    print()
    check_line()


if __name__ == "__main__":
    main()
