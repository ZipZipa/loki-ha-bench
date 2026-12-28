# Loki on several hosts, and stalls made by an even load

Loki 3.7.11 on three VMs with S3 storage: 3 monolithic replicas and Distributed with 3 ingesters, without Kafka. Related to [grafana/loki#27308](https://github.com/grafana/loki/issues/27308). It repeats part of [`deployment-modes`](../deployment-modes) and corrects it.

[PROTOCOL.md](PROTOCOL.md) has the questions, the expectations written before the runs, the exclusion rules and every later change with its reason.

## Findings

- **The load generator created latency spikes.** It fills 399 of 400 streams at almost the same rate. They reach `chunk_block_size` together, and pushes wait while an ingester compresses hundreds of blocks. This happens without any queries.
- **Two separate changes confirm it.** With unequal stream rates and the same total volume the spikes are gone. With 128 KiB blocks they come every 44 s instead of 88 s. CPU profiles show that the added CPU time is almost all block compression.
- **Under this even load**, Distributed had higher push p99 with queries over recent data, and lower push p99 with queries over old data. Its median p99 without queries was also lower in the latter setup, with overlapping ranges.
- **With unequal rates the comparison came out similar.** Distributed had lower push p99 with queries over old data in 5 of 5 blocks, and no clear difference over recent data (lower in 1 of 5).

## Limits

- With unequal stream rates there is no matching control without queries, so those runs only compare the two setups.
- Queries over recent and old data differ in volume, time range and read path, not only in age.
- Synthetic load, one tenant, one Loki version, small VMs, runs of a few minutes, 3 or 5 runs per case.
- Whether real workloads can fill streams in step was not tested.
- VM disks are network volumes, and the hosts are shared with other tenants.

## Results

These tables are the output of `python3 report.py`, except where another script is named. `m3` is 3 monolithic replicas, `d3` is Distributed.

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
| Old data loaded, restart, 15 queries/min over old data, unequal stream rates (`UH15`) | 5 | 219 (97–231) | 76 (70–95) | 87 (69–108) | 62 (59–64) |
| Old data loaded, restart, 15 queries/min over recent data, unequal stream rates (`UR15`) | 5 | 261 (106–284) | 304 (170–595) | 196 (75–210) | 212 (78–253) |

### Stalls without queries

| Case | Setup | Pushes over 400 ms, by run | When, s after the window starts |
|---|---|---|---|
| Equal stream rates, 256 KiB blocks (`ON`) | m3 | 3, 3, 3 | 20, 108 |
| Equal stream rates, 256 KiB blocks (`ON`) | d3 | 3, 3, 3 | 20, 21, 108 |
| Unequal stream rates, 256 KiB blocks (`UN`) | m3 | 0, 0, 0 | - |
| Unequal stream rates, 256 KiB blocks (`UN`) | d3 | 0, 0, 0 | - |
| Equal stream rates, 128 KiB blocks (`B128`) | m3 | 3, 3, 3 | 20, 21, 64, 107, 108 |
| Equal stream rates, 128 KiB blocks (`B128`) | d3 | 3, 3, 3 | 20, 64, 107 |

### What the queries read

This table is the output of `python3 volume.py`. It uses only the files in `results`. The data volume counts every copy that was read. Loki records the speed and the time of each query together, so their product gives the bytes. For old data the table has medians of exact values only. The sign ≈ marks estimates for recent data, where the time seen by the client replaces Loki's own for some queries. One three-replica run of UR15 has no volume, because whole queries could not be told apart from their parts.

| Case | Mode | Data per query, MB | Queries measured exactly | Chunks per query | From cache, % | Lines from ingesters, thousands | Ingester-node CPU, cores |
|---|---|---|---|---|---|---|---|
| PN | 3 replicas | - | - | - | - | - | 0.28 (0.28–0.28) |
| PN | Distributed | - | - | - | - | - | 0.19 (0.19–0.19) |
| OH15 | 3 replicas | 414 (386–505) | 75 of 150 | 1614 (1215–1619) | 98 (97–98) | 0 (0–0) | 1.02 (0.96–1.13) |
| OH15 | Distributed | 336 (257–378) | 146 of 150 | 830 (419–836) | 96 (93–97) | 0 (0–0) | 0.19 (0.18–0.19) |
| OH30 | 3 replicas | 454 (372–531) | 101 of 300 | 1616 (814–1622) | 99 (98–99) | 0 (0–0) | 1.84 (1.51–2.06) |
| OH30 | Distributed | 254 (242–272) | 223 of 300 | 421 (420–822) | 97 (97–98) | 0 (0–0) | 0.19 (0.18–0.19) |
| PR15 | 3 replicas | ≈ 722 (720–730) | 40 of 90 | 2167 (2164–2200) | 100 (100–100) | 383 (383–384) | 1.68 (1.67–1.70) |
| PR15 | Distributed | ≈ 717 (714–727) | 86 of 90 | 1614 (830–1630) | 87 (86–93) | 276 (271–278) | 1.15 (0.89–1.19) |
| ON | 3 replicas | - | - | - | - | - | 0.28 (0.28–0.28) |
| ON | Distributed | - | - | - | - | - | 0.20 (0.20–0.20) |
| OB15 | 3 replicas | ≈ 710 (699–716) | 68 of 150 | 45 (38–64) | 100 (100–100) | 383 (381–384) | 1.54 (1.51–1.58) |
| OB15 | Distributed | 631 (579–638) | 150 of 150 | 21 (18–22) | 91 (89–92) | 304 (303–309) | 1.22 (1.12–1.26) |
| UH15 | 3 replicas | 538 (379–548) | 72 of 150 | 1622 (817–1624) | 98 (95–98) | 0 (0–0) | 1.20 (0.94–1.24) |
| UH15 | Distributed | 267 (242–317) | 150 of 150 | 820 (418–824) | 96 (93–97) | 0 (0–0) | 0.20 (0.19–0.20) |
| UR15 | 3 replicas | ≈ 735 (704–756) | 53 of 150 | 2193 (1231–2243) | 100 (100–100) | 383 (382–384) | 1.72 (1.50–1.74) |
| UR15 | Distributed | ≈ 703 (620–739) | 138 of 150 | 1581 (1505–1620) | 92 (87–95) | 257 (253–270) | 1.08 (0.83–1.18) |

1302 of 1980 queries measured exactly.
Spread of the exact values within a run over old data: up to 4.4%.
Client time minus Loki time: 1.5-14.7 ms, median 2.0 ms.

### CPU profiles of 6 s, mean of 3 nodes and 2 profiles

| Setup | Quiet, CPU s | Stall, CPU s | Added by cutting and compressing blocks |
|---|---|---|---|
| m3 | 0.45 | 1.24 | 99% |
| d3 | 0.28 | 1.10 | 94% |

82 runs: 107,511,750 line IDs expected in the read-back, 0 missing, 0 failed requests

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
    ./unequal.sh      # 20 runs

## Files

- `results/main`, `control`, `mechanism`, `unequal`: `NAME.json` has every request with its time, latency and status, `NAME.summary.json` the numbers, `.state` the containers right after the measurement, `series.log` the output of the series
- `results/mechanism/*.pprof`: CPU profiles, open them with `go tool pprof`
- `results/*/environment.txt`: versions and checksums of the scripts at the start of each series
- `results/metrics`: what the queries read and the CPU use of the ingesters, extracted from the Prometheus data of the runs. The metrics are `loki_logql_querystats_bytes_processed_per_seconds`, `loki_logql_querystats_latency_seconds`, `loki_chunk_fetcher_fetched_size_bytes`, `loki_logql_querystats_ingester_sent_lines_total` and `process_cpu_seconds_total`
- `order*.txt`: the random order of the runs
- `main.go`: the generator from `deployment-modes` with the `-uneven` flag, added before the mechanism runs. `run.sh` and `loki.yaml` got their block size and profiling settings at the same time

Host addresses, the S3 endpoint and the SSH user are replaced in the published files (`node-1` to `node-3`). The full Prometheus data and ping logs are not included because of their size and the addresses in them.
