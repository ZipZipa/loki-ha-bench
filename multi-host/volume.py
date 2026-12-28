#!/usr/bin/env python3
"""Print what the queries read in every case, as a Markdown table. Usage: volume.py

Needs only the files in results/. results/metrics has the metrics of every run:
query-metrics.jsonl.gz: samples of the query speed, query time and CPU counters
read-volume.jsonl: how much the chunk and ingester counters grew while the queries ran
"""

import gzip
import json
from pathlib import Path
from statistics import median

RESULTS = Path(__file__).resolve().parent / "results"
SETUPS = {"m3": "3 replicas", "d3": "Distributed"}
# case: folder in results, queries
CASES = {
    "PN": ("control", "no queries"),
    "OH15": ("main", "old data, 15/min"),
    "OH30": ("main", "old data, 30/min"),
    "PR15": ("control", "recent data, 15/min"),
    "ON": ("control", "no queries"),
    "OB15": ("main", "recent data, 15/min"),
    "UH15": ("unequal", "old data, 15/min"),
    "UR15": ("unequal", "recent data, 15/min"),
}


def cell(values):
    return f"{median(values):.0f} ({min(values):.0f}–{max(values):.0f})"


def finished_queries(r):
    """Whole queries: scrape time, count, sum of speeds, sum of times, count of query parts.

    Loki 3.7.11 records the speed (bytes per second) and the time of a query in the same call.
    If a scrape interval has one record, their product is the number of bytes processed.
    """

    def series(key, port, **labels):
        total = {}
        for x in r[key]:
            if x["port"] == port and all(x["labels"].get(k) == v for k, v in labels.items()):
                for t, v in x["v"]:
                    total[t] = total.get(t, 0) + v
        return total

    out = []
    for port in sorted({x["port"] for x in r["lat"]}):
        if port in ("3109", "3110"):
            continue  # queriers of Distributed: parts of queries, not whole queries
        # The Distributed frontend records only whole queries, a monolithic replica also their parts
        labels = {} if port == "3108" else {"sharded": "true"}
        speed, count = series("rate", port, **labels), series("rate_n", port, **labels)
        parts = {} if port == "3108" else series("rate_n", port, sharded="false")
        time = series("lat", port)
        last = (0, 0, 0, 0)
        for t in sorted(time):
            now = (speed.get(t, last[0]), count.get(t, last[1]), parts.get(t, last[2]), time[t])
            if now[1] > last[1]:
                out.append(
                    (t, int(now[1] - last[1]), now[0] - last[0], now[3] - last[3], now[2] - last[2])
                )
            last = now
    return sorted(out)


def processed(r):
    """Bytes per query of a run: exact values, mean over all queries, client minus Loki time."""
    case, setup, _ = r["name"].split("-")
    raw = json.loads((RESULTS / CASES[case][0] / f"{r['name']}.json").read_text())
    took = sorted(
        (q["t"] + q["ms"] / 1e3 - raw["query_start"], q["ms"] / 1e3) for q in raw["queries"]
    )
    exact, total, seen, gaps = [], 0, 0, []
    for t, n, speed, time, parts in finished_queries(r):
        mine = [ms for _, ms in took[seen : seen + n]]
        if n == 1 and parts == 0:
            exact.append(speed * time)
            total += speed * time
            near = [ms for end, ms in took if t - 2.3 <= end <= t + 0.1]
            if len(near) == 1:
                gaps.append(near[0] - time)
        elif mine:
            total += speed * sum(mine) / len(mine)
        seen += n
    return exact, total / seen if seen == len(took) else None, gaps


def main():
    rows, exact_n, queries_n, gaps, spread = {}, 0, 0, [], 0
    with gzip.open(RESULTS / "metrics/query-metrics.jsonl.gz", "rt") as f:
        metrics = {r["name"]: r for r in map(json.loads, f)}
    for text in (RESULTS / "metrics/read-volume.jsonl").read_text().splitlines():
        r = json.loads(text)
        case, setup, _ = r["name"].split("-")
        o = dict(cpu=sum(r["cpu"].get(p, 0) for p in ("3101", "3102", "3103")) / 120)
        n = r["queries"]
        if n:
            exact, mean, gap = processed(metrics[r["name"]])
            exact_n, queries_n, gaps = exact_n + len(exact), queries_n + n, gaps + gap
            if "old" in CASES[case][1]:  # the volume is the same for every query of a run
                mean = median(exact)
                spread = max(spread, (max(exact) - min(exact)) / mean)
            chunks = sum(r["fetched_n"].values())
            o.update(
                exact=len(exact),
                n=n,
                mb=mean / 1e6 if mean else None,
                chunks=chunks / n,
                cache=100 * r["fetched_n"].get("cache", 0) / chunks,
                lines=sum(r["lines"].values()) / n / 1e3,
            )
        rows.setdefault((case, setup), []).append(o)
    columns = ["Case", "Mode", "Data per query, MB", "Queries measured exactly", "Chunks per query"]
    columns += ["From cache, %", "Lines from ingesters, thousands", "Ingester-node CPU, cores"]
    lines = [f"| {' | '.join(columns)} |", "|---" * len(columns) + "|"]
    for case in CASES:
        for setup in SETUPS:
            g = rows.get((case, setup))
            if g:
                cols = [
                    cell([o[k] for o in g if o[k] is not None]) if k in g[0] else "-"
                    for k in ("mb", "chunks", "cache", "lines")
                ]
                cpu = [o["cpu"] for o in g]
                exact, n = sum(o.get("exact", 0) for o in g), sum(o.get("n", 0) for o in g)
                if n and "recent" in CASES[case][1] and exact < n:
                    cols[0] = "≈ " + cols[0]
                cols.insert(1, f"{exact} of {n}" if n else "-")
                cols.append(f"{median(cpu):.2f} ({min(cpu):.2f}–{max(cpu):.2f})")
                lines.append(f"| {case} | {SETUPS[setup]} | {' | '.join(cols)} |")
    print("\n".join(lines))
    print(f"\n{exact_n} of {queries_n} queries measured exactly.")
    print(f"Spread of the exact values within a run over old data: up to {spread:.1%}.")
    print(
        f"Client time minus Loki time: {min(gaps) * 1e3:.1f}-{max(gaps) * 1e3:.1f} ms, "
        f"median {median(gaps) * 1e3:.1f} ms."
    )


if __name__ == "__main__":
    main()
