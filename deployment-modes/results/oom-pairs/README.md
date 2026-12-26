# The 36 paired runs: OOM kill without and with GOMEMLIMIT/GOGC

Files: `<run>.summary.json` and `go-<run>.summary.json`, field `state`.

| Run | Without | With |
|---|---|---|
| B-q8-m1-1 | ok | ok |
| B-q8-m1-2 | ok | ok |
| B-q8-m1-3 | ok | ok |
| B-q8-m3-1 | OOM | ok |
| B-q8-m3-2 | OOM | ok |
| B-q8-m3-3 | OOM | ok |
| B-q8-m6-1 | OOM | ok |
| B-q8-m6-2 | OOM | ok |
| B-q8-m6-3 | OOM | ok |
| B-q8-d3-1 | OOM | ok |
| B-q8-d3-2 | OOM | ok |
| B-q8-d3-3 | OOM | ok |
| H-q8-m1-1 | ok | ok |
| H-q8-m1-2 | ok | ok |
| H-q8-m1-3 | ok | ok |
| H-q8-m3-1 | ok | ok |
| H-q8-m3-2 | ok | ok |
| H-q8-m3-3 | OOM | ok |
| H-q8-m6-1 | OOM | ok |
| H-q8-m6-2 | OOM | ok |
| H-q8-m6-3 | OOM | ok |
| H-q8-d3-1 | OOM | ok |
| H-q8-d3-2 | OOM | ok |
| H-q8-d3-3 | OOM | ok |
| B-q2-m3-1 | ok | ok |
| B-q2-m3-2 | ok | ok |
| B-q2-m3-3 | ok | ok |
| B-q2-m6-1 | OOM | ok |
| B-q2-m6-2 | ok | ok |
| B-q2-m6-3 | OOM | ok |
| B-q2-d3-1 | OOM | ok |
| B-q2-d3-2 | ok | ok |
| B-q2-d3-3 | OOM | ok |
| GB-all-m3-1 | OOM | ok |
| GB-all-m3-2 | OOM | ok |
| GB-all-m3-3 | OOM | ok |
| **Total of 36** | **23** | **0** |
