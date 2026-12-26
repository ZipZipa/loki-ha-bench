#!/usr/bin/env python3
"""What happens to Loki delete requests when the compactor leader changes?

Starts three `-target=all` replicas and an S3-compatible store in Docker, then:

1. pushes four streams and restarts the replicas so that the chunks reach the bucket;
2. deletes stream a through a replica that is not the leader, and stream b through the leader;
3. deletes stream c through the leader and stops that leader one second later;
4. brings the old leader back and keeps changing leaders until the replica that accepted
   the request for a becomes the leader, at most five times.

Stream d is never deleted. After every step the script prints the leader, the chunk objects in
the bucket and the delete requests that each replica knows about.

Usage: failover.py IMAGE TAG [stop|kill]
"""

import collections
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG = os.path.join(HERE, "loki-s3.yaml")
STORE_IMAGE = "pgsty/silo:RELEASE.2026-09-16T00-00-00Z"
CLIENT_IMAGE = "pgsty/mc@sha256:6dbd022bd3c11bad8242646240b8fcd28f6facc1121b3616f6d0a49771f05080"

RUN = f"lokidel-{os.getpid()}"  # name prefix, network and label of this run only
REPLICAS = (1, 2, 3)
STREAMS = "abcd"
LINES_PER_STREAM = 100
MAX_FAILOVERS = 5
LEADER_TIMEOUT_S = 20 * 60  # a killed leader stays in the ring for about 10 minutes


def say(*parts):
    print(time.strftime("%H:%M:%S", time.gmtime()), *parts, flush=True)


# --- Docker -----------------------------------------------------------------


def docker(*args, check=True):
    result = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and result.returncode:
        raise SystemExit(f"docker {args[0]} failed: {result.stderr[-400:]}")
    return result


def container(replica):
    return f"{RUN}-{replica}"


def start_store(secret):
    docker(
        "run", "-d", "--name", f"{RUN}-s3", "--label", f"run={RUN}",
        "--network", RUN, "--network-alias", "lsd-s3", "--memory", "400m",
        "-e", "MINIO_ROOT_USER=loki", "-e", f"MINIO_ROOT_PASSWORD={secret}",
        "--entrypoint", "silo", STORE_IMAGE, "server", "/data",
    )  # fmt: skip


def start_replica(replica, image):
    docker(
        "run", "-d", "--name", container(replica), "--label", f"run={RUN}",
        "--hostname", f"loki-{replica}", "--network", RUN, "--network-alias", "lsd-seed",
        "-p", f"127.0.0.1:1330{replica}:3100", "--memory", "500m",
        "-e", "GOMEMLIMIT=425MiB", "-e", "GOGC=80",
        "-v", f"{CONFIG}:/etc/loki/r.yaml:ro",
        image, "-config.file=/etc/loki/r.yaml", "-target=all",
    )  # fmt: skip


def save_logs(tag):
    for replica in REPLICAS:
        result = docker("logs", container(replica), check=False)
        with open(os.path.join(HERE, f"failover-log-{tag}-{replica}.txt"), "w") as f:
            f.write(result.stdout + result.stderr)


def clean_up():
    ids = docker("ps", "-aq", "--filter", f"label=run={RUN}", check=False).stdout.split()
    if ids:
        docker("rm", "-fv", *ids, check=False)
    docker("network", "rm", RUN, check=False)


# --- Loki API ---------------------------------------------------------------


def http(replica, path, body=None, params=None, timeout=20):
    """Return (status, text). Status 0 means that there was no HTTP response."""
    url = f"http://127.0.0.1:1330{replica}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    request = urllib.request.Request(
        url,
        data=body,
        method="GET" if body is None else "POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()[:200]
    except Exception as error:
        return 0, type(error).__name__


def wait_ready(replica, attempts=150):
    for _ in range(attempts):
        if http(replica, "/ready", timeout=2)[0] == 200:
            return
        time.sleep(1)
    raise SystemExit(f"replica {replica} is not ready")


def push_streams(now):
    """Push 100 lines to each stream, with timestamps 10 minutes in the past."""
    streams = []
    for name in STREAMS:
        values = [[str((now - 600 + n) * 10**9), f"line {n}"] for n in range(LINES_PER_STREAM)]
        streams.append({"stream": {"job": "del", "target": name}, "values": values})
    status, _ = http(1, "/loki/api/v1/push", body=json.dumps({"streams": streams}).encode())
    if status != 204:
        raise SystemExit(f"push failed: HTTP {status}")


def send_delete(replica, stream, now):
    params = {
        "query": '{job="del",target="%s"}' % stream,
        "start": now - 700,
        "end": now - 400,
    }
    status, _ = http(replica, "/loki/api/v1/delete", body=b"", params=params)
    say(f"delete {stream} through replica {replica}: HTTP {status}")


def known_requests(replica):
    """Delete requests that this replica returns, as (request ID, stream, status)."""
    status, text = http(replica, "/loki/api/v1/delete")
    try:
        return [
            (
                request["request_id"],
                re.search(r'target="(.)"', request["query"]).group(1),
                request["status"],
            )
            for request in json.loads(text) or []
        ]
    except Exception:
        return [("ERR", status, text[:80])]


def leaders(running):
    """Replicas that currently run the compactor."""
    pattern = re.compile(r"^loki\w*compactor_running(\{.*\})? 1$", re.M)
    return [r for r in running if pattern.search(http(r, "/metrics", timeout=5)[1])]


def wait_for_leader(running):
    current = []
    for _ in range(LEADER_TIMEOUT_S):
        current = leaders(running)
        if len(current) == 1:
            return current[0]
        time.sleep(1)
    raise SystemExit(f"INCONCLUSIVE: no single leader within 20 minutes, got {current}")


# --- Bucket -----------------------------------------------------------------


class Bucket:
    def __init__(self, secret):
        self.host = f"MC_HOST_s=http://loki:{secret}@lsd-s3:9000"

    def client(self, command, *docker_args):
        return docker(
            "run", "--rm", "--memory", "100m", "--network", RUN, *docker_args,
            "-e", self.host, "--entrypoint", "sh", CLIENT_IMAGE, "-c", command,
            check=False,
        )  # fmt: skip

    def create(self):
        for _ in range(30):
            if self.client("mc mb --ignore-existing s/loki").returncode == 0:
                return
            time.sleep(1)
        raise SystemExit("the object store did not start")

    def chunks_per_stream(self):
        """Count the chunk objects of each stream.

        A failed or partial download must never look like "the chunks were deleted". So check the
        exit codes, compare the files with the listing and require the control stream d.
        """
        problem = ""
        for _ in range(3):
            listing = self.client("mc ls -r --json s/loki/fake/")
            listed = sum(
                '"type":"file"' in line.replace(" ", "") for line in listing.stdout.splitlines()
            )
            folder = tempfile.mkdtemp(dir=HERE, prefix=".obs")
            copy = self.client("mc cp -q -r s/loki/fake/ /out/", "-v", f"{folder}:/out")
            found = count_streams(folder)
            shutil.rmtree(folder, ignore_errors=True)

            commands_ok = listing.returncode == 0 and copy.returncode == 0
            complete = listed == sum(found.values())
            if commands_ok and complete and found["d"] and not found["?"]:
                return dict(sorted(found.items()))
            problem = (
                f"list exit {listing.returncode}, copy exit {copy.returncode}, "
                f"listed {listed}, copied {dict(found)} {(listing.stderr + copy.stderr)[-200:]}"
            )
            time.sleep(5)
        raise SystemExit(f"INCONCLUSIVE: cannot verify the objects in the bucket: {problem}")


def count_streams(folder):
    """Every chunk starts with its labels in plain text. '?' counts files without a known one."""
    found = collections.Counter()
    for path, _, files in os.walk(folder):
        for name in files:
            with open(os.path.join(path, name), "rb") as f:
                match = re.search(rb'"target":"([abcd])"', f.read())
            found[match.group(1).decode() if match else "?"] += 1
    return found


# --- Scenario ---------------------------------------------------------------


def observe(label, running, bucket, history):
    """Print and record the leader, the chunk objects and the requests each replica knows."""
    leader = leaders(running)
    objects = bucket.chunks_per_stream()
    say("==", label, "| leader", leader, "| up", running, "| chunk objects", objects)
    requests = {}
    for replica in running:
        requests[replica] = known_requests(replica)
        say(f"   replica {replica}: requests {requests[replica]}")
    history.append(
        dict(
            label=label,
            t=time.time(),
            leader=leader,
            up=list(running),
            objects=objects,
            replicas=requests,
        )
    )


def replace_leader(leader):
    """Stop the leader until another replica takes over, then start it again."""
    say("stopping leader", leader)
    docker("stop", "-t", "90", container(leader))
    others = [r for r in REPLICAS if r != leader]
    for _ in range(180):
        if leaders(others):
            break
        time.sleep(1)
    docker("start", container(leader))
    wait_ready(leader)


def run_scenario(image, how, bucket, history):
    everyone = list(REPLICAS)

    # 1. Push the streams and flush them to the bucket with a graceful restart.
    for replica in everyone:
        start_replica(replica, image)
    for replica in everyone:
        wait_ready(replica)
    time.sleep(20)
    now = int(time.time())
    push_streams(now)
    say("image", image, "| failover by docker", how, "| streams pushed")
    time.sleep(5)
    docker("stop", "-t", "90", *map(container, everyone))
    docker("start", *map(container, everyone))
    for replica in everyone:
        wait_ready(replica)
    time.sleep(40)

    first_leader = wait_for_leader(everyone)
    non_leader = next(r for r in everyone if r != first_leader)
    observe("before any delete", everyone, bucket, history)

    # 2. One delete through a non-leader, one through the leader.
    send_delete(non_leader, "a", now)
    send_delete(first_leader, "b", now)
    time.sleep(150)
    observe("150 s after deletes of a (non-leader) and b (leader)", everyone, bucket, history)

    # 3. One more delete through the leader, which goes away before it can process the request.
    send_delete(first_leader, "c", now)
    time.sleep(1)
    say("stopping leader", first_leader)
    grace = ["-t", "90"] if how == "stop" else []
    docker(how, *grace, container(first_leader))
    running = [r for r in everyone if r != first_leader]

    # 4. Change leaders until the replica that accepted the request for a is elected.
    for number in range(1, MAX_FAILOVERS + 1):
        leader = wait_for_leader(running)
        say(f"failover {number}: new leader {leader} (request a was accepted by {non_leader})")
        time.sleep(20)
        observe(f"failover {number}, soon after", running, bucket, history)
        if number == 1:
            docker("start", container(first_leader))
            wait_ready(first_leader)
            running = everyone
            say("old leader", first_leader, "is back")
        time.sleep(180)
        observe(f"failover {number}, 200 s later", running, bucket, history)

        current = leaders(running)
        if current == [non_leader]:
            say("the replica that accepted request a became the leader: True")
            return
        if number < MAX_FAILOVERS:
            replace_leader(current[0] if current else leader)
    say("the replica that accepted request a became the leader: False")


def main():
    if len(sys.argv) not in (3, 4) or sys.argv[3:] not in ([], ["stop"], ["kill"]):
        raise SystemExit(__doc__)
    image, tag = sys.argv[1:3]
    how = sys.argv[3] if len(sys.argv) == 4 else "stop"
    with open(CONFIG) as f:
        secret = re.search(r"secret_access_key: ([^}\s]+)", f.read()).group(1)

    bucket = Bucket(secret)
    history = []
    try:
        docker("network", "create", RUN)
        start_store(secret)
        bucket.create()
        run_scenario(image, how, bucket, history)
    finally:
        with open(os.path.join(HERE, f"failover-{tag}.json"), "w") as f:
            json.dump(history, f, indent=1)
        save_logs(tag)
        clean_up()


if __name__ == "__main__":
    main()
