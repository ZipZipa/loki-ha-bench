# Loki deployment modes under the same load

Loki 3.7.11: monolithic with 1, 3 and 6 replicas, and Distributed with 3 ingesters, without Kafka. Every setup gets 6 CPU and 3000 MiB in total. Related to [grafana/loki#27308](https://github.com/grafana/loki/issues/27308).

## Scope and limits

All experiments ran on a single laptop with a synthetic workload, three runs for each combination of configuration and query scenario. The goal is to compare how the architectures behave under controlled conditions, not to give general recommendations on sizing production resources.

- **One physical host can't show the full benefits of a distributed architecture.** All components share the same CPU, memory bandwidth, disk and network stack. Spreading load over several servers, isolation between hosts and real network latency were not tested.
- Storage is a shared local volume, not real object storage.
- The workload is small: one tenant, one hot stream, runs of a few minutes.
- The Distributed results depend on how the CPU and memory are split between the components.
- With three runs per case, the tables show ranges, not statistics.

## Correction

The "queries over recent data" results overstate the effect of queries. Those runs used a fresh start, and there the generator, which fills almost all streams at the same rate, causes push latency spikes even without queries. Don't compare the recent-data and old-data columns with each other. See [`multi-host`](../multi-host) for the tests.

## Results

These tables are the output of `python3 report.py`.

### 75 queries per minute: p99 push latency, ms

| Setup | Before queries | Queries over recent data | Queries over 5-hour-old data |
|---|---|---|---|
| Monolithic, 1 replica, RF 1 | 39–75 | 82–198 | 43–57 |
| Monolithic, 3 replicas, RF 3 | 41–58 | 116–336 | 60–100 |
| Monolithic, 6 replicas, RF 3 | 40–46 | 175–343 | 94–138 |
| Distributed, 3 ingesters, RF 3 | 41–48 | 391–656 | 42–65 |

### The same runs: queries

| Setup | Data | p50, ms | p99, ms | Finished in the 2-minute window, of 150 | Failed | Streams per ingester |
|---|---|---|---|---|---|---|
| Monolithic, 1 replica, RF 1 | recent | 546–670 | 726–1037 | 149–150 | 0 | 402 |
| Monolithic, 1 replica, RF 1 | 5 hours old | 713–897 | 764–973 | 149–150 | 0 | 403 |
| Monolithic, 3 replicas, RF 3 | recent | 559–706 | 928–3005 | 149 | 0 | 402 |
| Monolithic, 3 replicas, RF 3 | 5 hours old | 633–815 | 766–986 | 149–150 | 0 | 403 |
| Monolithic, 6 replicas, RF 3 | recent | 587–645 | 1983–5143 | 145–148 | 0 | 183–234 |
| Monolithic, 6 replicas, RF 3 | 5 hours old | 470–598 | 750–1221 | 150 | 0 | 279–322 |
| Distributed, 3 ingesters, RF 3 | recent | 583–716 | 875–22252 | 133–150 | 0 | 402 |
| Distributed, 3 ingesters, RF 3 | 5 hours old | 812–1216 | 1407–2397 | 149 | 0 | 403 |

Read-back: 31,493,898 line IDs expected in 24 runs, 0 missing, 56 failed read requests that were repeated.

### 8 parallel queries over 5-hour-old data, with the Go settings

| Setup | p99 push latency, ms | Queries finished in about 1 minute |
|---|---|---|
| Monolithic, 1 replica, RF 1 | 62–66 | 173–178 |
| Monolithic, 3 replicas, RF 3 | 281–308 | 228–245 |
| Monolithic, 6 replicas, RF 3 | 599–677 | 248–272 |
| Distributed, 3 ingesters, RF 3 | 41–43 | 81–93 |

### Runs with an OOM kill

| Series | Without the Go settings | With them |
|---|---|---|
| 8 parallel queries, recent and old data, all setups | 16 of 24 | 0 of 24 |
| 2 parallel queries, recent data, all but the single replica | 4 of 9 | 0 of 9 |
| 8 parallel queries, stricter query limits, 3 replicas | 3 of 3 | 0 of 3 |
| **All pairs** | 23 of 36 | 0 of 36 |
| More data (stress), 1 replica | 0 of 3 | 0 of 3 |
| More data (stress), 3 replicas | 3 of 3 | 1 of 3 |

One node killed under write load: all backlog accepted in 6 of 6 runs, with client retries.

Notes:

- The runs over 5-hour-old data first push that data and restart the nodes. With 6 replicas, streams from this preload stay in memory on other ingesters, so the stream counts are higher. Use the runs over recent data to see how streams are spread.
- "Before queries" covers both kinds of runs.
- With the Go settings, `GOMEMLIMIT` and `GOGC` were always set together. Their separate effects were not measured.
- The parallel-query series is a closed loop: a slow setup gets fewer queries, so compare its latency only together with the number of finished queries. The series at 75 queries per minute doesn't have this problem.
- Read-back shows that every line of the run could be queried afterwards. It is not a durability guarantee.

## Setups

| Setup | CPU and memory limits |
|---|---|
| Monolithic, 1 replica | 6 CPU, 3000 MiB |
| Monolithic, 3 replicas | 2 CPU, 1000 MiB each |
| Monolithic, 6 replicas | 1 CPU, 500 MiB each |
| Distributed | 3 ingesters: 1 CPU, 600 MiB; 2 queriers: 0.75 CPU, 300 MiB; 2 distributors: 0.5 CPU, 150 MiB; query frontend: 0.25 CPU, 150 MiB; query scheduler: 0.1 CPU, 75 MiB; compactor: 0.15 CPU, 75 MiB |

## Run it

Needs Docker with at least 6 CPU and about 5 GB of free memory, Go 1.25+, Python 3.8+, bash and curl. Uses ports 13201-13209 and 19091. Tested on macOS with Docker Desktop.

    ./suite.sh main           # 75 queries per minute, 24 runs, about 3.5 hours
    ./suite.sh oom-pairs      # with and without the Go settings, 72 runs
    ./suite.sh stress         # more data, 12 runs
    ./suite.sh replica-kill   # one node killed under load, 6 runs
    python3 report.py out     # the tables for your runs

New results go to `out/`. `NAME.summary.json` is written last, only if the run and all its checks succeeded. `suite.sh` skips a run only if this file exists, so failed runs are repeated the next time. For a single run, call `run.sh` with the flags from `suite.sh`.

Each run creates containers, a volume and a network named `lokibench-<pid>` and removes only those when it ends.

## Files

- `results/main`: the 24 runs at a fixed query rate. `*.summary.json` has the numbers, `*.raw.json` every request with its time, latency and status
- `results/oom-pairs`: the 36 runs without the Go settings and the same 36 with them (`go-`), with a [list](results/oom-pairs/README.md)
- `results/stress`, `results/replica-kill`: the smaller series
- `results/excluded`: the first `OH-d3-1`. The measurement finished, but a querier ran out of memory during the read-back check, so the run was repeated
- `main.go`: the load generator. Every log line has a unique ID
- `verify.py`: reads all lines back. It fails if an expected ID is missing, if there is an unknown ID, or if an ID has two different timestamps
- `collect.py`, `report.py`: turn the raw output into summaries, and the summaries into the tables above

The published runs were made with an earlier version of the scripts: same load, limits and Loki settings, but fixed container names and a Prometheus that kept running between runs. For the read-back, querier memory was raised to 900 MiB after the measurement in five of the six Distributed runs.
