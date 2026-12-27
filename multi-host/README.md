# Loki on several hosts, and stalls made by an even load

Loki 3.7.11 on three VMs with S3 storage: 3 monolithic replicas and Distributed with 3 ingesters, without Kafka. Related to [grafana/loki#27308](https://github.com/grafana/loki/issues/27308). It repeats part of [`deployment-modes`](../deployment-modes) and corrects it.

[PROTOCOL.md](PROTOCOL.md) has the questions, the expectations written before the runs, the exclusion rules and every later change with its reason.

## Findings

- **The load generator created latency spikes.** It fills 399 of 400 streams at almost the same rate. They reach `chunk_block_size` together, and pushes wait while an ingester compresses hundreds of blocks. This happens without any queries.
- **Two separate changes confirm it.** With unequal stream rates and the same total volume the spikes are gone. With 128 KiB blocks they come every 44 s instead of 88 s. CPU profiles show that the added CPU time is almost all block compression.
- **Under this even load**, Distributed had higher push p99 with queries over recent data, and lower push p99 with queries over old data. Its median p99 without queries was also lower in the latter setup, with overlapping ranges.

## Limits

- The query comparisons have not been repeated with unequal stream rates.
- Synthetic load, one tenant, one Loki version, small VMs, runs of a few minutes, 3 or 5 runs per case.
- Whether real workloads can fill streams in step was not tested.
- VM disks are network volumes, and the hosts are shared with other tenants.

## Results

These tables are the output of `python3 report.py`. `m3` is 3 monolithic replicas, `d3` is Distributed.

### Push latency during the 2-minute window, ms, median (range)

| Case | Runs per setup | p99, 3 replicas | p99, Distributed | p95, 3 replicas | p95, Distributed |
|---|---|---|---|---|---|
| Fresh start, no queries (`ON`) | 3 | 599 (589–609) | 591 (559–695) | 61 (60–66) | 52 (51–69) |
| Fresh start, 15 queries/min over recent data (`OB15`) | 5 | 817 (781–851) | 1161 (1086–1252) | 204 (201–225) | 200 (193–224) |
| Old data loaded, restart, no queries (`PN`) | 3 | 151 (113–152) | 110 (101–140) | 71 (68–76) | 78 (76–78) |
| Old data loaded, restart, 15 queries/min over recent data (`PR15`) | 3 | 267 (238–270) | 321 (252–344) | 198 (182–206) | 196 (116–231) |
| Old data loaded, restart, 15 queries/min over old data (`OH15`) | 5 | 176 (165–200) | 106 (93–127) | 81 (78–92) | 76 (70–84) |
| Old data loaded, restart, 30 queries/min over old data (`OH30`) | 5 | 211 (198–218) | 127 (94–130) | 138 (85–176) | 70 (69–74) |
| Fresh start, no queries, unequal stream rates (`UN`) | 3 | 78 (77–89) | 75 (74–78) | 67 (66–67) | 64 (63–65) |
| Fresh start, no queries, 128 KiB blocks (`B128`) | 3 | 416 (413–424) | 426 (418–440) | 57 (57–59) | 67 (48–84) |

### Stalls without queries

| Case | Setup | Pushes over 400 ms, by run | When, s after the window starts |
|---|---|---|---|
| Equal stream rates, 256 KiB blocks (`ON`) | m3 | 3, 3, 3 | 20, 108 |
| Equal stream rates, 256 KiB blocks (`ON`) | d3 | 3, 3, 3 | 20, 21, 108 |
| Unequal stream rates, 256 KiB blocks (`UN`) | m3 | 0, 0, 0 | - |
| Unequal stream rates, 256 KiB blocks (`UN`) | d3 | 0, 0, 0 | - |
| Equal stream rates, 128 KiB blocks (`B128`) | m3 | 3, 3, 3 | 20, 21, 64, 107, 108 |
| Equal stream rates, 128 KiB blocks (`B128`) | d3 | 3, 3, 3 | 20, 64, 107 |

### CPU profiles of 6 s, mean of 3 nodes and 2 profiles

| Setup | Quiet, CPU s | Stall, CPU s | Added by cutting and compressing blocks |
|---|---|---|---|
| m3 | 0.45 | 1.24 | 99% |
| d3 | 0.28 | 1.10 | 94% |

62 runs: 81,287,644 line IDs expected in the read-back, 0 missing, 0 failed requests

Runs that need a note:

- `results/excluded`: the first `OH15-m3-1`. The measurement finished, but the read-back ran two replicas out of memory. The run was repeated, and the memory limit for later read-backs was raised after the measurement.
- `B128-d3-1`, `-2` and `-3`: one ingester in each was killed for memory during the read-back, 2-3 minutes after the measurement. The latency numbers are not affected, and all line IDs were found through the other replicas. The `.state` files are from before the read-back and don't show it.
- `results/pilot` and `results/calibration` are trial runs used to choose the query rate. They are not part of the tables.

## Run it

Needs three Linux hosts with Docker and node_exporter on port 9100, a load host with Docker, SSH access from it to the three, Go 1.25+, Python 3.8+, `mc`, and an **empty** S3 bucket. **Every run deletes everything in that bucket when it ends.** The three hosts need free ports 3101-3109, 9101-9109 and 7901-7909.

    cp hosts.env.example hosts.env   # addresses
    cp s3.env.example s3.env         # bucket and keys
    go build -o modebench main.go
    ./series.sh       # 30 runs, about 5.5 hours
    ./control.sh      # 18 runs, about 3 hours
    ./mechanism.sh    # 14 runs, about 2 hours

## Files

- `results/main`, `control`, `mechanism`: `NAME.json` has every request with its time, latency and status, `NAME.summary.json` the numbers, `.state` the containers right after the measurement, `series.log` the output of the series
- `results/mechanism/*.pprof`: CPU profiles, open them with `go tool pprof`
- `results/*/environment.txt`: versions and checksums of the scripts at the start of each series
- `order*.txt`: the random order of the runs
- `main.go`: the generator from `deployment-modes` with the `-uneven` flag, added before the mechanism runs. `run.sh` and `loki.yaml` got their block size and profiling settings at the same time

Host addresses, the S3 endpoint and the SSH user are replaced in the published files (`node-1` to `node-3`). The raw Prometheus data and ping logs are not included because of their size and the addresses in them.
