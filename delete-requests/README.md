# Delete requests with 3 `-target=all` replicas

Default compactor mode, S3-compatible storage.

    python3 failover.py grafana/loki:4.0.0-rc.7 test stop

Needs Docker, Python 3.8+ and about 2.5 GB of free memory. Takes 10 to 40 minutes and uses ports 13301-13303.

**What it creates and deletes:** containers and a network named `lokidel-<pid>`. At the end, also after an error, it deletes the containers and volumes with the label `run=lokidel-<pid>` and that network. It doesn't touch anything else. If you kill the script with SIGKILL, remove them yourself. The access key in `loki-s3.yaml` is a throwaway value for the local container.

Streams: a = deleted through a non-leader, b = through the leader, c = through the leader right before it stops, d = control, never deleted.

The object of b can come back after a replica restarts, although its request is `processed`. A possible explanation is that the ingesters still hold the fresh logs and flush them again, but I have not established that cause. Look at the request statuses, and at the objects of a and c.

If the bucket can't be read completely, or no leader is elected, the script stops with `INCONCLUSIVE`.

The output of one complete run is in `results/`. Its request IDs `525cfabf` (a), `93b3f98f` (b) and `5199f916` (c) are easy to follow across the replicas.
