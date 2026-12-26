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

The outcome depends on which replica wins each election. Two complete runs on 4.0.0-rc.7 are in `results/`:

| Run | a, accepted by a non-leader | c, accepted by the leader right before it stopped |
|---|---|---|
| `4.0.0-rc.7-graceful-stop` | `525cfabf`: `received` until its replica was elected, then `processed` | `5199f916`: the old leader came back but was not elected again, still `received` at the end |
| `4.0.0-rc.7-old-leader-reelected` | `3d1d3df2`: `received` through three leader changes, `processed` after the fourth, when its replica was elected | `be6e64f5`: `processed` after the old leader came back and was elected again |

In both runs a request was processed only while the replica that had accepted it was the leader. The first run was made with an earlier version of the script that had the same steps.
