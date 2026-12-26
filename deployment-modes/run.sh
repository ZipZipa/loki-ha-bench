#!/bin/bash
# One benchmark run: start Loki, send logs and queries, save the numbers, remove everything.
#
# Usage: run.sh NAME TOPOLOGY [generator flags]
#   TOPOLOGY  m1, m3 or m6: monolithic with 1, 3 or 6 replicas; d3: Distributed with 3 ingesters
#
# Every topology gets 6 CPU and 3000 MiB in total. suite.sh has the settings of the published runs.
#
# Environment:
#   OUT         output folder, default ./out
#   GOSET=1     Go settings of the Loki Helm chart: GOMEMLIMIT = 85% of the memory limit, GOGC=80
#   VERIFY=1    read every line back after the measurement and check its ID
#   PRELOAD_MB  first push this much 5-hour-old data
#   KILLNODE    kill this node 50 s after the load starts, start it again 30 s later
#   QCONC, TSDBPAR, BATCH   query limits, see loki.yaml
#
# OUT/NAME.summary.json is written last, only if the run and all its checks succeeded.
set -euo pipefail
cd "$(dirname "$0")"

LOKI_IMAGE=grafana/loki:3.7.11@sha256:4c86f2ad5003304c8da84d29da2279b04eb999d716f8089c88e4fa4a44b0781e
PROM_IMAGE=prom/prometheus:v3.8.0@sha256:d936808bdea528155c0154a922cd42fd75716b8bb7ba302641350f9f3eaeba09

if [ $# -lt 2 ]; then
  sed -n '2,5p' "$0"
  exit 1
fi
name=$1
topology=$2
shift 2

export OUT=${OUT:-$PWD/out}
run=lokibench-$$ # name prefix, network and label of everything this run creates
result=$OUT/$name
config=$result.loki.yaml
first_port=13201
last_port=13200
push_urls=
query_urls=

# --- helpers ---

loki_containers() {
  docker ps -aq --filter "label=run=$run" --filter label=role=loki
}

clean_up() {
  docker ps -aq --filter "label=run=$run" | xargs docker rm -fv >/dev/null 2>&1 || true
  docker volume rm "$run-shared" >/dev/null 2>&1 || true
  docker network rm "$run" >/dev/null 2>&1 || true
}

# start_node NAME TARGET REPLICATION_FACTOR CPUS MEMORY_MIB ROLES
#   ROLES: any of "seed" (memberlist), "push" and "query" (gets this traffic from the generator)
start_node() {
  local node=$1 target=$2 rf=$3 cpus=$4 memory=$5 roles=$6
  local options=()
  last_port=$((last_port + 1))
  local url=http://127.0.0.1:$last_port

  case $roles in *seed*) options+=(--network-alias bench-seed) ;; esac
  case $roles in *push*) push_urls=${push_urls:+$push_urls,}$url ;; esac
  case $roles in *query*) query_urls=${query_urls:+$query_urls,}$url ;; esac
  if [ -n "${GOSET:-}" ]; then
    options+=(-e "GOMEMLIMIT=$((memory * 85 / 100))MiB" -e GOGC=80)
  fi

  docker run -d --name "$run-$node" --hostname "$node" \
    --label "run=$run" --label role=loki \
    --network "$run" --network-alias "bench-$node" --network-alias bench-metrics \
    -p "127.0.0.1:$last_port:3100" \
    --cpus "$cpus" --memory "${memory}m" --memory-swap "${memory}m" \
    -e "RF=$rf" -e "QCONC=${QCONC:-4}" -e "TSDBPAR=${TSDBPAR:-128}" -e "BATCH=${BATCH:-50}" \
    -e "FLUSH=${PRELOAD_MB:+true}" \
    -v "$run-shared:/shared" -v "$config:/etc/loki/bench.yaml:ro" \
    ${options[@]+"${options[@]}"} \
    "$LOKI_IMAGE" -config.file=/etc/loki/bench.yaml -config.expand-env=true "-target=$target" \
    >/dev/null
}

wait_ready() {
  local port container
  for port in $(seq $first_port $last_port); do
    for _ in $(seq 120); do
      curl -sf -m 2 "http://127.0.0.1:$port/ready" >/dev/null && continue 2
      sleep 1
    done
    echo "NOT READY: port $port" >&2
    for container in $(loki_containers); do
      docker logs "$container" 2>&1 | tail -3 >&2
    done
    exit 1
  done
}

# --- steps ---

start_infrastructure() {
  docker network create --label "run=$run" "$run" >/dev/null
  docker volume create --label "run=$run" "$run-shared" >/dev/null
  docker run --rm --user 0 -v "$run-shared:/shared" --entrypoint sh "$PROM_IMAGE" \
    -c 'chmod 777 /shared'
  docker run -d --name "$run-prom" --label "run=$run" --network "$run" \
    -p 127.0.0.1:19091:9090 \
    -v "$PWD/prometheus.yml:/etc/prometheus/prometheus.yml:ro" "$PROM_IMAGE" >/dev/null
}

start_monolithic() {
  local replicas=$1 rf=$2 i
  cp loki.yaml "$config"
  for i in $(seq "$replicas"); do
    start_node "a$i" all "$rf" $((6 / replicas)) $((3000 / replicas)) seed,push,query
  done
}

start_distributed() {
  local i
  awk '{ print } /^common:/ { print "  compactor_grpc_address: \"bench-comp:9095\"" }' \
    loki.yaml >"$config"
  cat dist.yaml >>"$config"

  #                                               CPU  MiB
  for i in 1 2 3; do start_node "ing$i" ingester 3 1 600 seed; done
  for i in 1 2; do start_node "dist$i" distributor 3 0.5 150 push; done
  start_node sched query-scheduler 3 0.1 75 none
  start_node fe query-frontend 3 0.25 150 query
  for i in 1 2; do start_node "qr$i" querier 3 0.75 300 none; done
  start_node comp compactor 3 0.15 75 none
}

# Push 5-hour-old data, then restart gracefully: its chunks and index reach the shared storage.
preload() {
  ./modebench -url "$push_urls" -hot 1 -hot-share 0.5 -streams 400 \
    -steady-mb 0.1 -steady-s 1 -rate-mb 5 -backlog-mb "$PRELOAD_MB" -tail-s 1 \
    -ts-offset 5h -seed 77 >"$result.preload" 2>/dev/null
  loki_containers | xargs docker stop -t 90 >/dev/null
  loki_containers | xargs docker start >/dev/null
  wait_ready
  sleep 10
}

kill_and_restart_node() {
  sleep 50
  docker kill "$run-$KILLNODE" >/dev/null
  sleep 30
  docker start "$run-$KILLNODE" >/dev/null
}

measure() {
  if ! ./modebench -url "$push_urls" -query-url "$query_urls" "$@" \
    >"$result.json" 2>"$result.err"; then
    echo "GENERATOR FAILED" >&2
    tail -15 "$result.err" >&2
    exit 1
  fi
  sleep 3
  # shellcheck disable=SC2046 # one argument per container ID
  docker inspect $(loki_containers) \
    --format '{{.Name}} oom={{.State.OOMKilled}} running={{.State.Running}}' |
    sed "s/$run-//" >"$result.state"
  python3 -I collect.py "$name" "$topology"
}

# The measurement is already saved. Queriers get more memory so that the check can't kill them.
read_back() {
  local querier
  for querier in $(docker ps -a --filter "label=run=$run" --filter "name=$run-qr" --format '{{.Names}}'); do
    docker update --memory 900m --memory-swap 900m "$querier" >/dev/null
    docker start "$querier" >/dev/null
  done
  sleep 5
  wait_ready
  python3 -I verify.py "$name" "$query_urls"
}

# --- run ---

mkdir -p "$OUT"
rm -f "$result.summary.json" "$result.measured.json"
if [ ! -x modebench ] || [ main.go -nt modebench ]; then
  go build -o modebench .
fi

trap clean_up EXIT
start_infrastructure
case $topology in
  m1) start_monolithic 1 1 ;;
  m3) start_monolithic 3 3 ;;
  m6) start_monolithic 6 3 ;;
  d3) start_distributed ;;
  *)
    echo "unknown topology: $topology" >&2
    exit 1
    ;;
esac
wait_ready
sleep 8

if [ -n "${PRELOAD_MB:-}" ]; then preload; fi
if [ -n "${KILLNODE:-}" ]; then kill_and_restart_node & fi
measure "$@"
if [ -n "${VERIFY:-}" ]; then read_back; fi
mv "$result.measured.json" "$result.summary.json"
