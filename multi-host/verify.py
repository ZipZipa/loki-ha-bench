#!/usr/bin/env python3
"""Read every line of a run back and compare the IDs with what the generator sent.

The check passes only if every expected ID is found, no unknown ID is found, and no ID appears
with two different timestamps. The result is added to OUT/NAME.measured.json either way, and
the exit code is 1 if the check failed.

Usage: OUT=dir verify.py NAME URL[,URL...]
"""

import concurrent.futures
import itertools
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request

PAGE = 5000  # lines per request, Loki's default maximum
SEGMENTS = 64  # the time range is read in this many parts
WORKERS = 4
ATTEMPTS = 6
LINE_ID = re.compile(r'"id":"([a-z]+\d*)-(\d+)"')


class Reader:
    def __init__(self, urls):
        self.urls = itertools.cycle(urls)
        self.errors = []

    def page(self, start, end):
        params = dict(query='{job="bench"}', start=start, end=end, limit=PAGE, direction="forward")
        for attempt in range(ATTEMPTS):
            url = next(self.urls) + "/loki/api/v1/query_range?" + urllib.parse.urlencode(params)
            try:
                with urllib.request.urlopen(url, timeout=60) as response:
                    return json.load(response)["data"]["result"]
            except Exception as error:
                self.errors.append(repr(error)[:120])
                time.sleep(1 + attempt)
        raise RuntimeError(f"page failed: {self.errors[-1]}")

    def segment(self, start, end):
        """All (timestamp, sender, number) in a part of the time range."""
        seen = set()
        while start < end:
            count = 0
            last = start
            for stream in self.page(start, end):
                for timestamp, line in stream["values"]:
                    count += 1
                    timestamp = int(timestamp)
                    last = max(last, timestamp)
                    sender, number = LINE_ID.search(line).groups()
                    seen.add((timestamp, sender, int(number)))
            if count < PAGE:
                break
            if last == start:
                raise RuntimeError(f"more than {PAGE} lines at one timestamp")
            # Lines with the last timestamp are read again; the set removes the repeats.
            start = last
        return seen


def read_all(reader, start, end):
    """Return {sender: {number: timestamp}} and how many IDs had a second timestamp."""
    step = (end - start) // SEGMENTS + 1
    found = {}
    copies = 0

    def read(index):
        first = start + index * step
        return reader.segment(first, min(first + step, end))

    with concurrent.futures.ThreadPoolExecutor(WORKERS) as pool:
        for lines in pool.map(read, range(SEGMENTS)):
            for timestamp, sender, number in lines:
                numbers = found.setdefault(sender, {})
                if number in numbers and numbers[number] != timestamp:
                    copies += 1
                numbers[number] = timestamp
    return found, copies


def main():
    name, urls = sys.argv[1], sys.argv[2].split(",")
    path = os.path.join(os.environ["OUT"], name)
    with open(path + ".json") as f:
        raw = json.load(f)
    sent = raw["ids"]  # {sender: number of lines}, IDs are 0..n-1
    if not sum(sent.values()):
        sys.exit("CHECK FAILED: the generator sent no lines")

    began = time.time()
    reader = Reader(urls)
    # The backlog has timestamps from the 40 minutes before the burst.
    start = int((raw["burst_start"] - 41 * 60) * 1e9)
    end = int((raw["end"] + 5) * 1e9)
    found, copies = read_all(reader, start, end)

    missing = {
        sender: sum(number not in found.get(sender, {}) for number in range(count))
        for sender, count in sent.items()
    }
    unknown = sum(
        number >= sent.get(sender, 0) for sender, numbers in found.items() for number in numbers
    )
    result = dict(
        sent=sum(sent.values()),
        found=sum(len(numbers) for numbers in found.values()),
        missing=sum(missing.values()),
        missing_by_sender=missing,
        unknown_ids=unknown,
        same_id_other_timestamp=copies,
        read_errors=len(reader.errors),
        seconds=round(time.time() - began),
    )
    print(json.dumps(result))

    with open(path + ".measured.json") as f:
        summary = json.load(f)
    summary["verify"] = result
    with open(path + ".measured.json", "w") as f:
        json.dump(summary, f)

    checks = ("missing", "unknown_ids", "same_id_other_timestamp")
    failed = [f"{check}={result[check]}" for check in checks if result[check]]
    if failed:
        sys.exit("CHECK FAILED: " + ", ".join(failed))


if __name__ == "__main__":
    main()
