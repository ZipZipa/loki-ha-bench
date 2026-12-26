# Delete requests with 3 `-target=all` replicas

Default compactor mode, S3-compatible storage.

    python3 failover.py grafana/loki:4.0.0-rc.7 test stop

The last argument is how the first leader goes away: `stop` (graceful) or `kill`. The scenario is in `run_scenario()`:

1. Push four streams and restart the replicas, so that the chunks reach the bucket.
2. Delete a through a replica that is not the leader, and b through the leader.
3. Delete c through the leader and stop that leader one second later.
4. Bring the old leader back and change leaders until the replica that accepted the request for a is elected, at most five times.

Needs Docker, Python 3.8+ and about 2.5 GB of free memory. Takes 10 to 40 minutes and uses ports 13301-13303.

**What it creates and deletes:** containers and a network named `lokidel-<pid>`. At the end, also after an error, it deletes the containers and volumes with the label `run=lokidel-<pid>` and that network. It doesn't touch anything else. If the script itself is killed (anything other than Ctrl+C), remove them yourself. The access key in `loki-s3.yaml` is a throwaway value for the local container.

Streams: a = deleted through a non-leader, b = through the leader, c = through the leader right before it stops, d = control, never deleted.

The object of b can come back after a replica restarts, although its request is `processed`. A possible explanation is that the ingesters still hold the fresh logs and flush them again, but I have not established that cause. The same can happen to c after its request was processed. The request statuses are the main result.

If the bucket can't be read completely, or no leader is elected, the script stops with `INCONCLUSIVE`.

## Results

A request was processed only while the replica that had accepted it was the leader. So the outcome depends on which replica wins each election.

### Leader changes, 4.0.0-rc.7

Leaders are listed in the order in which they were observed. Every run has a `.txt` log and a `.json` file in `results/`.

| Run | Leaders | a: accepted by a non-leader | c: accepted by the leader right before it went away |
|---|---|---|---|
| `4.0.0-rc.7-stop-1` | 3, 1 | `69711338`, replica 1: `processed` after replica 1 was elected | `84c0d141`, replica 3: `received` at the end |
| `4.0.0-rc.7-kill` | 3, 2 | `05a429ff`, replica 1: never elected, `received` at the end | `5d67c240`, replica 3: `received` at the end |
| `4.0.0-rc.7-stop-2` | 1, 3, 2 | `66db4866`, replica 2: `processed` after replica 2 was elected | `c177c106`, replica 1: `received` at the end |
| `4.0.0-rc.7-graceful-stop` | 2, 3, 1 | `525cfabf`, replica 1: `processed` after replica 1 was elected | `5199f916`, replica 2: `received` at the end |
| `4.0.0-rc.7-old-leader-reelected` | 2, 3, 2, 3, 1 | `3d1d3df2`, replica 1: `processed` after replica 1 was elected | `be6e64f5`, replica 2: `processed` after replica 2 was elected again |

Two more runs:

- `4.0.0-rc.7-kill-no-leader` is not counted. An earlier version of the script stopped waiting after 3 minutes, before a new leader was elected.
- `3.7.11-stop`, leaders 2, 3, 2, 3, 2: a (`458d3742`, replica 1) was still `received` at the end, because replica 1 was never elected. c (`a7ab8853`, replica 2) was processed after replica 2 was elected again.

### Stable leader

The logs in `results/stable-leader/` come from a simpler script without leader changes, which used the same `loki-s3.yaml`. One stream was deleted through a non-leader and one through the leader. The last check was about 10 minutes after the requests (`after +480s` in the logs counts from the previous check).

| Runs | Accepted by a non-leader | Accepted by the leader |
|---|---|---|
| `3.7.11-1`, `3.7.11-2`, `4.0.0-rc.7-1`, `4.0.0-rc.7-2` | `received`, chunk still in the bucket | `processed`, chunk gone |
| `4.0.0-rc.7-main-worker` (`horizontal_scaling_mode`: replica 1 is `main`, the others are `worker`) | HTTP `404`, not accepted | `processed`, chunk gone |

### Reading the logs

The logs are unedited, except that lines added by the shell around the output of `4.0.0-rc.7-graceful-stop` and `4.0.0-rc.7-old-leader-reelected` were removed. Request IDs, request statuses, observed compactor leadership and chunk object counts are the evidence used in this report. The logs also include query results ("lines seen", `lines_a`, `lines_b`). These are actual responses from Loki, but the shortened test intervals may affect them. We therefore draw no conclusions about query correctness or permanent physical deletion from these observations.

All logs except `4.0.0-rc.7-old-leader-reelected` were made with earlier versions of the scripts, which counted objects without checking for download errors. The control stream d was found in every check of the leader change runs.
