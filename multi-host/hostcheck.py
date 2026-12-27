#!/usr/bin/env python3
"""Add the state of the hosts during the measurement to OUT/NAME.measured.json.

CPU steal and usage per host (node_exporter) and ping from the load host. Nothing here fails a run.
Usage: OUT=dir hostcheck.py NAME
"""

import glob
import json
import os
import re
import sys
import urllib.parse
import urllib.request


def query(expression, start, end):
    params = urllib.parse.urlencode(dict(query=expression, start=start, end=end, step=2))
    with urllib.request.urlopen("http://127.0.0.1:19091/api/v1/query_range?" + params) as response:
        return json.load(response)["data"]["result"]


def main():
    path = os.path.join(os.environ["OUT"], sys.argv[1])
    with open(path + ".json") as f:
        raw = json.load(f)
    start, end = raw["burst_start"], raw["burst_end"]
    hosts = {}
    for key, mode in (("steal", 'mode="steal"'), ("busy", 'mode!~"idle|iowait|steal"')):
        expression = 'sum by(instance)(rate(node_cpu_seconds_total{%s}[10s]))' % mode
        for series in query(expression, start, end):
            numbers = [float(value) for _, value in series["values"]]
            host = hosts.setdefault(series["metric"]["instance"], {})
            host[key + "_max_cores"] = round(max(numbers), 3)
            host[key + "_mean_cores"] = round(sum(numbers) / len(numbers), 3)
    pings = {}
    for name in glob.glob(glob.escape(path) + ".ping-*"):
        with open(name) as f:
            times = sorted(float(x) for x in re.findall(r"time=([\d.]+)", f.read()))
        pings[name.split(".ping-")[1]] = dict(
            count=len(times), p50=times[len(times) // 2], max=times[-1],
            over_10_ms=sum(t > 10 for t in times),
        )
    with open(path + ".measured.json") as f:
        summary = json.load(f)
    summary["hosts"], summary["ping_ms"] = hosts, pings
    with open(path + ".measured.json", "w") as f:
        json.dump(summary, f)
    print(json.dumps(dict(hosts=hosts, ping_ms=pings)))


if __name__ == "__main__":
    main()
