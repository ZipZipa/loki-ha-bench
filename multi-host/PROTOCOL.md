# Protocol of the multi-host series, Loki 3.7.11

Written on 2026-12-26, before the first run of the series and after two trial and four calibration runs. Trial and calibration runs are not part of the results.

## Question

How much do heavy queries slow down writes with 3 monolithic replicas and with Distributed, when every node is a separate host and data is in S3? Does the answer depend on the load?

## Cases

| Case | Data the queries read | Queries per minute |
|---|---|---|
| OB15 | recent | 15 |
| OH15 | about 5 hours old | 15 |
| OH30 | about 5 hours old | 30 |

Each case runs with both setups (m3, d3), 5 times: 30 runs. Blocks of 6 runs, one for each case and setup, in a random order inside the block (order.txt, made before the start). The write load, the Loki limits (6 CPU and 3000 MiB for a setup) and the Go settings are the same in all runs.

## How the query rate was chosen

The first trial used 75 per minute, as on the laptop. On these hosts it overloads the queries: 28 of 150 succeeded with Distributed over old data, 136 of 150 with 3 replicas over recent data. The rule set before the calibration was "the highest rate at which every query of both setups succeeds". 30 per minute passed it, but the Distributed queue kept growing (median query time 16 s in the first half, 43 s in the second). The rule was therefore changed after seeing the calibration: no failed queries and no growing queue. That gives 15. 30 is kept as the second level, where Distributed is expected to be overloaded. Recent data was not calibrated at 15.

## Measures

- Main: p99 push latency while queries run (2 minutes, about 290 pushes). All 5 values are shown, with the median. It rests on a few slowest pushes, so p50 and p95 are reported too.
- The same before the queries, in the same run.
- Queries: p50, p95, failed, finished in the window, highest number in flight.
- Queue growth: median query time of the second half divided by the first half. Above 1.5 the run is called overloaded. Overloaded runs stay in the results.

## Expectations

1. OH15: queries raise p99 push latency less with Distributed than with 3 replicas.
2. OB15: Distributed has no such advantage, because its ingesters also serve these queries.
3. OH30: Distributed is overloaded on reads, 3 replicas are not. Its push latency stays lower.
4. Every ingester holds all streams in both setups (RF 3, 3 ingesters).

Results are published whether or not they match.

## Exclusions

A run is excluded and repeated only if:

- it didn't finish, or the read-back check failed;
- mean CPU steal on any Loki host was above 0.2 cores during the measurement;
- more than 1% of the pings to any Loki host took over 10 ms.

An OOM kill, failed queries or high latency are results, not reasons to exclude. If the read-back fails because lines are missing, that is reported as a result as well. Excluded runs are kept and published.

## Limits known in advance

VM disks are network volumes, the hosts are shared with other tenants, the load is synthetic, 5 runs per case. Milliseconds can't be compared with the laptop series: the hardware and the query rate differ.

## Amendments

- 2026-12-26, 23:37, after the first two runs. In OH15-m3-1 the measurement finished, but the read-back that followed ran two of the three replicas out of memory (23:32:39 and 23:32:40, the measurement ended at 23:32:01), so the check failed. The run is excluded, kept in `failed/`, and repeated. From now on the memory limit of the nodes that serve queries is raised to 3000 MiB after the measurement, in both setups; before, only the Distributed queriers got more (900 MiB). Nothing before the end of the measurement changed. The original protocol has SHA-256 a6b3bcf10e28b08c523e62a7d4a9c4dbc70a3a0b3189a19b01f5d2cb39f7fb65.
- 2026-12-27, 00:30, after 6 completed runs. A run is called overloaded only if the median query time grows more than 1.5 times and at least 5 queries were in flight at once. Over recent data the ratio was 1.43 and 1.49 with never more than 1 query in flight: the queried range gets more data during the run, there is no queue. In the overloaded calibration run 19 queries were in flight. This only changes a label, not which runs are used.
- 2026-12-27, written about 04:40, after all 30 runs; the first launch failed before any run, the runs started about 09:55. **Exploratory control, not planned in advance.** In every OB15 run of both setups the slowest pushes fall at the same moments, about 20 and 108 seconds after the queries start, and they set the p99. The laptop runs over recent data have stalls at the same moments, with 1, 3 and 6 replicas and with Distributed, although the query rate was different. The OH runs, with the same write load, don't have them. OB and OH differ in two things: which data is queried, and whether old data was pushed first and Loki restarted. The control separates them:

  | Case | Old data pushed first, Loki restarted | Queries |
  |---|---|---|
  | ON | no | none |
  | PN | yes | none |
  | PR15 | yes | recent data, 15 per minute |

  Both setups, 3 runs each, 18 runs in a random order inside blocks (order-control.txt). If ON has the same stalls, they are not caused by queries. If PR15 doesn't have them, they depend on the fresh start.
- 2026-12-27, before the mechanism runs. **Test of a suspected mechanism**, formed after the control series. All 18 control runs finished; the long stalls (over 400 ms) appear in all 6 ON runs and in no PN run.

  Suspected mechanism: an ingester compresses a chunk block inside the push path when a stream has collected `chunk_block_size` (256 KiB) of uncompressed data. The generator fills 399 of the 400 streams at nearly the same rate, so they reach that size almost together, and pushes wait while hundreds of blocks are compressed. Calculated from the load settings and 8 bytes per line for structured metadata: 21 and 110 s after the query window starts, every 88 s. Observed: about 20-21 and 108 s.

  All runs are on a fresh start without queries, with the load of the ON runs:

  | Case | What changes | Runs |
  |---|---|---|
  | UN | only the distribution: stream rates are evenly spaced between 0.5 and 1.5 of the average (`-uneven`); the total write volume stays the same | 3 per setup |
  | B128 | only `chunk_block_size`: 128 KiB; the generator sends the same as in ON | 3 per setup |
  | PF | nothing; CPU profiles (6 s) of the nodes with an ingester around both stalls and in two quiet periods | 1 per setup |

  Predictions, written before the runs:
  1. UN: no push over 400 ms in the query window, and a lower p99 than in every ON run (559-695 ms).
  2. B128: the main prediction is the period. Stalls every 44 s instead of 88 s: at about 21, 66 and 110 s, within 4 s. The 66 s stall doesn't exist in ON. The stalls should be shorter, but not necessarily by half.
  3. PF: in the stall profiles, compression (`compress/flate`, `Serialise`, `cut`) takes most of the added CPU time compared with the quiet profiles.
  4. Garbage collector pauses are too short to explain the stalls. Already checked in ON-m3-1, ON-m3-2 and ON-d3-2: at most 0.25 ms in total within any 2 s, against stalls of 600-1000 ms.

  The mechanism counts as confirmed only if 1, 2 and 3 all hold. If they don't, that is reported too. PF runs are only used for the profiles, because profiling itself costs CPU. The order of the 12 other runs is random inside blocks (order-mechanism.txt).

  The generator got the `-uneven` flag. Without it, a local comparison showed identical backlog lines per stream and identical steady bytes per stream before and after the change.
- 2026-12-27, 16:50, results of the mechanism test. All 14 runs finished at the first attempt, none is excluded, 0 of the checked IDs missing.
  1. UN: held. No push over 400 ms in 6 runs; p99 77-89 ms (m3) and 74-78 ms (d3), against 589-609 and 559-695 ms in ON.
  2. B128: held. In all 6 runs the stalls are at 20-21, 64 and 107-108 s; the longest pushes there take 413-453 ms, against 559-994 ms in ON.
  3. PF: held. `MemChunk.cut` accounts for about 99% (m3) and 94% (d3) of the CPU time added in the stall profiles.

  In each of the 3 B128-d3 runs one ingester (600 MiB) was killed for memory during the read-back, 2-3 minutes after the measurement ended. The measurements are not affected and all IDs were still found through the other replicas.
- 2026-12-27, before the runs with unequal streams. **Do the conclusions about the setups hold with unequal stream rates?** The main series used equal rates, which cause compression stalls, and prepared the two query cases differently (a fresh start for recent data, old data and a restart for old data). Now both are the same in every run: `-uneven`, old data loaded first, Loki restarted. Only the queried data and the setup differ.

  | Case | Data the queries read | Queries per minute |
  |---|---|---|
  | UR15 | recent | 15 |
  | UH15 | about 5 hours old | 15 |

  Both setups, 5 runs each: 20 runs, in a random order inside blocks of 4 (order-unequal.txt). The load of the old data itself is the same as in the main series. Measures and exclusion rules don't change. The baseline is the minute before the queries in the same run.

  Expectations, written before the runs:
  1. UH15: p99 push latency during the queries is lower with Distributed than with 3 replicas, as in OH15.
  2. UR15: Distributed is not better than 3 replicas, as in OB15 and PR15.
  3. No stalls at 20 and 108 s: in both cases p99 is lower than in the matching runs with equal rates (UR15 against PR15, UH15 against OH15).

  A setup is called better in a case only if its p99 is lower in all 5 blocks. Otherwise the result is "no clear difference". Results are reported whether or not they match.
- 2026-12-28, results of the runs with unequal streams. All 20 runs finished on 2026-12-27 at the first attempt, none is excluded, 0 of 26,224,106 line IDs missing, no OOM kills, no failed requests.
  1. UH15: held by the rule. Distributed had a lower p99 in all 5 blocks, median 76 against 219 ms. In block 5 the difference was only 95 against 97 ms.
  2. UR15: held. Distributed was lower in 1 of 5 blocks, median 304 against 261 ms: no clear difference by the rule.
  3. Held only in part. No stalls at 20 and 108 s without queries were expected here and none are visible as a fixed pattern, but p99 was not lower in every matching case: UH15 against OH15 is 76 against 106 ms with Distributed and 219 against 176 ms with 3 replicas; UR15 against PR15 is 304 against 321 and 261 against 267 ms, with overlapping ranges.
  Noticed while reading these results, not planned: the generator starts one push every second and a query every 4 s from the same clock, so in every run about 30 pushes start within a few milliseconds of a query. With queries over recent data these pushes are slow in most runs (median 90-190 ms) but not in UR15-m3-5, UR15-d3-1 and PR15-d3-1 (about 30 ms), and those runs also have the lowest p99 of their case or close to it. With old data they are not slow (median 26-31 ms). The offset in time is the same in slow and fast runs, so it doesn't explain the difference. The cause is not known, and the effect of this alignment was not tested.
