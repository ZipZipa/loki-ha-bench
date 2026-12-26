#!/usr/bin/env python3
"""Turn the raw output of one run and its Prometheus metrics into OUT/NAME.measured.json.

run.sh renames this file to NAME.summary.json after all checks of the run have passed.

Usage: OUT=dir collect.py NAME TOPOLOGY
"""

import json
import os
import sys
import urllib.parse
import urllib.request

PROMETHEUS = "http://127.0.0.1:19091/api/v1/query_range?"
RSS = 'process_resident_memory_bytes{job="loki"}'
CPU = 'process_cpu_seconds_total{job="loki"}'
STREAMS = "sum by(instance)(loki_ingester_memory_streams)"
WAL_BYTES = "sum by(instance)(loki_ingester_wal_logged_bytes_total)"
QUEUE_P99 = (
    "histogram_quantile(0.99, sum by (le) "
    "(increase(loki_query_scheduler_queue_duration_seconds_bucket[%ds])))"
)


def prometheus(expression, start, end):
    params = urllib.parse.urlencode(dict(query=expression, start=start, end=end, step=2))
    with urllib.request.urlopen(PROMETHEUS + params, timeout=20) as response:
        return json.load(response)["data"]["result"]


def values(series):
    return [float(value) for _, value in series["values"]]


def percentile(numbers, p):
    if not numbers:
        return None
    ordered = sorted(numbers)
    return round(ordered[min(len(ordered) - 1, int(len(ordered) * p))], 1)


def phase(pushes, start, end):
    """Push latency, CPU and memory of all nodes between two moments."""
    selected = [push for push in pushes if start <= push["t"] < end]
    latencies = [push["ms"] for push in selected]

    memory = prometheus(RSS, start, end)
    total_by_time = {}
    for series in memory:
        for moment, value in series["values"]:
            total_by_time[moment] = total_by_time.get(moment, 0) + float(value)
    node_peaks = [max(values(series)) for series in memory]

    cpu_seconds = 0
    for series in prometheus(CPU, start, end):
        numbers = values(series)
        cpu_seconds += max(0, numbers[-1] - numbers[0])

    return dict(
        push_p50=percentile(latencies, 0.5),
        push_p99=percentile(latencies, 0.99),
        push_fail=sum(push["code"] // 100 != 2 for push in selected),
        pushes=len(selected),
        cpu_cores=round(cpu_seconds / (end - start), 2),
        rss_total_peak_mb=round(max(total_by_time.values(), default=0) / 1e6),
        rss_node_max_mb=round(max(node_peaks, default=0) / 1e6),
    )


def max_in_flight(queries):
    events = [(q["t"], 1) for q in queries] + [(q["t"] + q["ms"] / 1e3, -1) for q in queries]
    current = highest = 0
    for _, change in sorted(events):
        current += change
        highest = max(highest, current)
    return highest


def streams_per_ingester(start, end):
    return {
        series["metric"]["instance"]: int(max(values(series)))
        for series in prometheus(STREAMS, start, end)
    }


def wal_rate_per_ingester(start, end):
    rates = {}
    for series in prometheus(WAL_BYTES, start, end):
        numbers = values(series)
        rate = (numbers[-1] - numbers[0]) / (end - start) / 1e6
        rates[series["metric"]["instance"]] = round(rate, 2)
    return rates


def query_window(raw, start, end):
    """Numbers for the fixed time window in which queries were started."""
    queries = raw["queries"]
    ok = [q for q in queries if q["code"] == 200]
    queue = prometheus(QUEUE_P99 % int(end - start), end, end + 1)
    discarded = prometheus(
        "sum(loki_discarded_samples_total)", raw["burst_start"], raw["burst_end"]
    )
    return dict(
        window=phase(raw["pushes"], start, end),
        q_started=len(queries),
        q_p99=percentile([q["ms"] for q in ok], 0.99),
        q_done_in_window=sum(q["t"] + q["ms"] / 1e3 <= end for q in ok),
        q_max_inflight=max_in_flight(queries),
        sched_queue_p99_s=round(values(queue[0])[-1], 3) if queue else None,
        discarded_samples=max(values(discarded[0]), default=0) if discarded else 0,
    )


def main():
    name, topology = sys.argv[1:3]
    path = os.path.join(os.environ["OUT"], name)
    with open(path + ".json") as f:
        raw = json.load(f)
    with open(path + ".state") as f:
        state = [line.strip() for line in f]

    raw["queries"] = raw["queries"] or []
    start, end, queries_start = raw["burst_start"], raw["burst_end"], raw["query_start"]
    ok = [q["ms"] for q in raw["queries"] if q["code"] == 200]

    summary = dict(
        name=name,
        topology=topology,
        write=phase(raw["pushes"], start + 5, queries_start),
        mixed=phase(raw["pushes"], queries_start, end),
        queries_ok=len(ok),
        queries_failed=len(raw["queries"]) - len(ok),
        q_p50=percentile(ok, 0.5),
        q_p95=percentile(ok, 0.95),
        streams_per_ingester=streams_per_ingester(start, end),
        wal_mb_s_per_ingester=wal_rate_per_ingester(start, end),
        backlog_sent=raw["backlog"]["bytes"],
        backlog_acked=raw["backlog"]["acked_bytes"],
        state=[line for line in state if "oom=true" in line or "running=false" in line],
    )
    if "query_dur" in raw:
        summary.update(query_window(raw, queries_start, queries_start + raw["query_dur"]))

    with open(path + ".measured.json", "w") as f:
        json.dump(summary, f)
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
