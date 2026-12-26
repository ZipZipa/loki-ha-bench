#!/usr/bin/env python3
"""Print the result tables from the run summaries.

Usage: report.py [DIR]   (default: the published results)
"""

import glob
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SETUPS = {
    "m1": "Monolithic, 1 replica, RF 1",
    "m3": "Monolithic, 3 replicas, RF 3",
    "m6": "Monolithic, 6 replicas, RF 3",
    "d3": "Distributed, 3 ingesters, RF 3",
}


def load(folder):
    summaries = {}
    for path in glob.glob(folder + "/**/*.summary.json", recursive=True):
        if os.sep + "excluded" + os.sep in path:
            continue
        with open(path) as f:
            summaries[os.path.basename(path)[: -len(".summary.json")]] = json.load(f)
    return summaries


def runs(summaries, case):
    names = [f"{case}-{number}" for number in (1, 2, 3)]
    return [summaries[name] for name in names if name in summaries]


def spread(numbers):
    numbers = [number for number in numbers if number is not None]
    if not numbers:
        return "-"
    low, high = min(numbers), max(numbers)
    return f"{low:.0f}" if low == high else f"{low:.0f}–{high:.0f}"


def table(title, header, rows):
    print(f"### {title}\n")
    print("| " + " | ".join(header) + " |")
    print("|" + "---|" * len(header))
    for row in rows:
        print("| " + " | ".join(map(str, row)) + " |")
    print()


def push_latency(summaries):
    for setup, title in SETUPS.items():
        recent, old = runs(summaries, f"OB-{setup}"), runs(summaries, f"OH-{setup}")
        yield (
            title,
            spread(run["write"]["push_p99"] for run in recent + old),
            spread(run["window"]["push_p99"] for run in recent),
            spread(run["window"]["push_p99"] for run in old),
        )


def query_results(summaries):
    for setup, title in SETUPS.items():
        for prefix, data in (("OB", "recent"), ("OH", "5 hours old")):
            selected = runs(summaries, f"{prefix}-{setup}")
            streams = [n for run in selected for n in run["streams_per_ingester"].values()]
            yield (
                title,
                data,
                spread(run["q_p50"] for run in selected),
                spread(run["q_p99"] for run in selected),
                spread(run["q_done_in_window"] for run in selected),
                sum(run["queries_failed"] for run in selected),
                spread(streams),
            )


def parallel_queries(summaries):
    for setup, title in SETUPS.items():
        selected = runs(summaries, f"go-H-q8-{setup}")
        yield (
            title,
            spread(run["mixed"]["push_p99"] for run in selected),
            spread(run["queries_ok"] for run in selected),
        )


def oom_kills(summaries):
    def count(cases):
        selected = [run for case in cases for run in runs(summaries, case)]
        killed = sum(any("oom=true" in line for line in run["state"]) for run in selected)
        return f"{killed} of {len(selected)}"

    eight = [f"{series}-{setup}" for series in ("B-q8", "H-q8") for setup in SETUPS]
    two = [f"B-q2-{setup}" for setup in ("m3", "m6", "d3")]
    strict = ["GB-all-m3"]
    series = {
        "8 parallel queries, recent and old data, all setups": eight,
        "2 parallel queries, recent data, all but the single replica": two,
        "8 parallel queries, stricter query limits, 3 replicas": strict,
        "**All pairs**": eight + two + strict,
        "More data (stress), 1 replica": ["A-m1"],
        "More data (stress), 3 replicas": ["A-m3"],
    }
    for title, cases in series.items():
        yield title, count(cases), count(f"go-{case}" for case in cases)


def main():
    summaries = load(sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "results"))

    table(
        "75 queries per minute: p99 push latency, ms",
        ["Setup", "Before queries", "Queries over recent data", "Queries over 5-hour-old data"],
        push_latency(summaries),
    )
    table(
        "The same runs: queries",
        [
            "Setup",
            "Data",
            "p50, ms",
            "p99, ms",
            "Finished in the 2-minute window, of 150",
            "Failed",
            "Streams per ingester",
        ],
        query_results(summaries),
    )
    checks = [run["verify"] for run in summaries.values() if run.get("verify")]
    print(
        f"Read-back: {sum(check['sent'] for check in checks):,} line IDs expected "
        f"in {len(checks)} runs, {sum(check['missing'] for check in checks)} missing, "
        f"{sum(check['read_errors'] for check in checks)} failed read requests "
        "that were repeated.\n"
    )
    table(
        "8 parallel queries over 5-hour-old data, with the Go settings",
        ["Setup", "p99 push latency, ms", "Queries finished in about 1 minute"],
        parallel_queries(summaries),
    )
    table(
        "Runs with an OOM kill",
        ["Series", "Without the Go settings", "With them"],
        oom_kills(summaries),
    )
    killed = runs(summaries, "K-m3") + runs(summaries, "K-d3")
    accepted = sum(run["backlog_sent"] == run["backlog_acked"] for run in killed)
    print(
        f"One node killed under write load: all backlog accepted in {accepted} "
        f"of {len(killed)} runs, with client retries."
    )


if __name__ == "__main__":
    main()
