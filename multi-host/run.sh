#!/bin/bash
# One benchmark run on several hosts with S3 storage. Runs on the load host.
#
# Usage: run.sh NAME TOPOLOGY [generator flags]
#   TOPOLOGY  m3: monolithic, one replica per host; d3: Distributed, components spread over 3 hosts
#
# The limits are the same as in the single-host benchmark: 6 CPU and 3000 MiB in total.
# hosts.env sets NODES (3 addresses), SSH_USER, S3_ENDPOINT and LOKI_IMAGE; s3.env has the bucket and keys.
# The bucket must be empty before a run, and is emptied after it.
#
# Environment: OUT, GOSET, VERIFY, PRELOAD_MB, QCONC, TSDBPAR, BATCH as in the single-host benchmark;
# BLOCK sets chunk_block_size in bytes, PROFILE takes CPU profiles.
# OUT/NAME.summary.json is written last, only if the run and all its checks succeeded.
set -euo pipefail
cd "$(dirname "$0")"
set -a
. ./hosts.env
. ./s3.env
set +a

PROM_IMAGE=prom/prometheus:v3.8.0@sha256:d936808bdea528155c0154a922cd42fd75716b8bb7ba302641350f9f3eaeba09
read -ra nodes <<<"$NODES"
name=$1
topology=$2
shift 2

export OUT=${OUT:-$PWD/out}
run=lokibench-$$
result=$OUT/$name
config=$result.loki.yaml
index=0       # every component gets its own ports: 3100, 9100 and 7900 + index
containers=() # "host container"
endpoints=()  # host:port
push_urls=
query_urls=
JOIN=
SCHEDULER=
COMPACTOR=

on() { DOCKER_HOST=ssh://$SSH_USER@$1 docker "${@:2}"; }

bucket() {
  MC_HOST_lb="https://$S3_ACCESS_KEY:$S3_SECRET_KEY@$S3_ENDPOINT" mc --quiet "$@"
}

clean_up() {
  local host
  kill "${ping_pids[@]}" 2>/dev/null || true
  for host in "${nodes[@]}"; do
    on "$host" ps -aq --filter "label=run=$run" | DOCKER_HOST=ssh://$SSH_USER@$host xargs -r docker rm -fv >/dev/null 2>&1 &
  done
  docker rm -fv "$run-prom" >/dev/null 2>&1 || true
  wait
  bucket rm --recursive --force "lb/$S3_BUCKET" >/dev/null 2>&1 || true
}

# start_node HOST_INDEX NAME TARGET REPLICATION_FACTOR CPUS MEMORY_MIB ROLES
start_node() {
  local host=${nodes[$1]} node=$2 target=$3 rf=$4 cpus=$5 memory=$6 roles=$7
  local options=()
  index=$((index + 1))
  local url=http://$host:$((3100 + index))
  case $roles in *push*) push_urls=${push_urls:+$push_urls,}$url ;; esac
  case $roles in *query*) query_urls=${query_urls:+$query_urls,}$url ;; esac
  if [ -n "${GOSET:-}" ]; then
    options+=(-e "GOMEMLIMIT=$((memory * 85 / 100))MiB" -e GOGC=80)
  fi
  # Keys are passed by name, so that they don't appear in the command line.
  on "$host" create --name "$run-$node" --label "run=$run" --network host \
    --cpus "$cpus" --memory "${memory}m" --memory-swap "${memory}m" \
    -e "NODE_IP=$host" -e "HTTP_PORT=$((3100 + index))" -e "GRPC_PORT=$((9100 + index))" \
    -e "GOSSIP_PORT=$((7900 + index))" -e "JOIN=$JOIN" -e "SCHEDULER=$SCHEDULER" -e "COMPACTOR=$COMPACTOR" \
    -e S3_ENDPOINT -e S3_BUCKET -e S3_ACCESS_KEY -e S3_SECRET_KEY \
    -e "RF=$rf" -e "QCONC=${QCONC:-4}" -e "TSDBPAR=${TSDBPAR:-128}" -e "BATCH=${BATCH:-50}" -e "BLOCK=${BLOCK:-262144}" \
    -e "FLUSH=${PRELOAD_MB:+true}" ${options[@]+"${options[@]}"} \
    "$LOKI_IMAGE" -config.file=/etc/loki/bench.yaml -config.expand-env=true "-target=$target" >/dev/null
  on "$host" cp -q "$config" "$run-$node:/etc/loki/bench.yaml"
  on "$host" start "$run-$node" >/dev/null
  containers+=("$host $run-$node")
  endpoints+=("$host:$((3100 + index))")
}

wait_ready() {
  local endpoint entry
  for endpoint in "${endpoints[@]}"; do
    for _ in $(seq 120); do
      curl -sf -m 2 "http://$endpoint/ready" >/dev/null && continue 2
      sleep 1
    done
    echo "NOT READY: $endpoint" >&2
    for entry in "${containers[@]}"; do
      # shellcheck disable=SC2086 # "host container"
      set -- $entry
      echo "$2: $(on "$1" logs "$2" 2>&1 | tail -3)" >&2
    done
    exit 1
  done
}

start_monolithic() {
  local i
  cp loki.yaml "$config"
  JOIN="\"${nodes[0]}:7901\",\"${nodes[1]}:7902\",\"${nodes[2]}:7903\""
  for i in 0 1 2; do start_node $i "a$((i + 1))" all 3 2 1000 push,query; done
}

start_distributed() {
  local i
  awk '{ print } /^common:/ { print "  compactor_grpc_address: \"${COMPACTOR}\"" }' loki.yaml >"$config"
  cat dist.yaml >>"$config"
  JOIN="\"${nodes[0]}:7901\",\"${nodes[1]}:7902\",\"${nodes[2]}:7903\""
  SCHEDULER=${nodes[2]}:9106
  COMPACTOR=${nodes[2]}:9107
  #                          host name    target       RF CPU  MiB  roles
  for i in 0 1 2; do start_node $i "ing$((i + 1))" ingester 3 1 600 none; done
  for i in 0 1; do start_node $i "dist$((i + 1))" distributor 3 0.5 150 push; done
  start_node 2 sched query-scheduler 3 0.1 75 none
  start_node 2 comp compactor 3 0.15 75 none
  start_node 2 fe query-frontend 3 0.25 150 query
  for i in 0 1; do start_node $i "qr$((i + 1))" querier 3 0.75 300 none; done
}

start_prometheus() {
  local list host
  list=$(printf '"%s",' "${endpoints[@]}")
  {
    echo 'global: {scrape_interval: 2s, scrape_timeout: 2s}'
    echo 'scrape_configs:'
    echo "  - {job_name: loki, static_configs: [{targets: [${list%,}]}]}"
    list=$(for host in "${nodes[@]}"; do printf '"%s:9100",' "$host"; done)
    echo "  - {job_name: node, static_configs: [{targets: [${list%,}]}]}"
  } >"$result.prometheus.yml"
  docker run -d --name "$run-prom" --network host \
    -v "$result.prometheus.yml:/etc/prometheus/prometheus.yml:ro" "$PROM_IMAGE" \
    --config.file=/etc/prometheus/prometheus.yml --web.listen-address=127.0.0.1:19091 >/dev/null
}

# all_nodes stop|start [options]: the same docker command for every container at once
all_nodes() {
  local entry pids=() pid
  for entry in "${containers[@]}"; do
    # shellcheck disable=SC2086 # "host container"
    set -- "$1" "${2:-}" $entry
    on "$3" "$1" ${2:+"$2"} "$4" >/dev/null &
    pids+=($!)
    set -- "$1" "$2"
  done
  for pid in "${pids[@]}"; do wait "$pid"; done
}

preload() {
  ./modebench -url "$push_urls" -hot 1 -hot-share 0.5 -streams 400 \
    -steady-mb 0.1 -steady-s 1 -rate-mb 5 -backlog-mb "$PRELOAD_MB" -tail-s 1 \
    -ts-offset 5h -seed 77 >"$result.preload" 2>/dev/null
  all_nodes stop --time=90
  all_nodes start
  wait_ready
  sleep 10
}

# CPU profiles of the 3 nodes with an ingester, 6 s each: around the two expected stalls (18 and 106 s after the
# queries would start, that is 80 s after the generator starts) and in two quiet periods.
profile() {
  local window endpoint start=$SECONDS
  for window in "98 stall1" "120 quiet1" "170 quiet2" "186 stall2"; do
    # shellcheck disable=SC2086 # "second name"
    set -- $window
    sleep $((start + $1 - SECONDS))
    local pids=() pid
    for endpoint in "${endpoints[@]:0:3}"; do
      curl -sf -m 20 -o "$result.$2-${endpoint%:*}.pprof" "http://$endpoint/debug/pprof/profile?seconds=6" &
      pids+=($!)
    done
    for pid in "${pids[@]}"; do wait "$pid" || echo "PROFILE FAILED: $2" >&2; done
  done
}

measure() {
  if ! ./modebench -url "$push_urls" -query-url "$query_urls" "$@" >"$result.json" 2>"$result.err"; then
    echo "GENERATOR FAILED" >&2
    tail -15 "$result.err" >&2
    exit 1
  fi
  sleep 3
  local entry
  for entry in "${containers[@]}"; do
    # shellcheck disable=SC2086 # "host container"
    set -- $entry
    on "$1" inspect "$2" --format '{{.Name}} oom={{.State.OOMKilled}} running={{.State.Running}}' | sed "s/$run-//"
  done >"$result.state"
  python3 -I collect.py "$name" "$topology"
}

# The measurement is already saved. Nodes that serve queries get more memory, so that reading
# everything back can't kill them.
read_back() {
  local entry
  for entry in "${containers[@]}"; do
    # shellcheck disable=SC2086 # "host container"
    set -- $entry
    case $2 in *-qr* | *-a[1-3])
      on "$1" update --memory 3000m --memory-swap 3000m "$2" >/dev/null
      on "$1" start "$2" >/dev/null
      ;;
    esac
  done
  sleep 5
  wait_ready
  python3 -I verify.py "$name" "$query_urls"
}

exec 9>/tmp/lokibench.lock
if ! flock -n 9; then
  echo "ANOTHER RUN IS IN PROGRESS" >&2
  exit 1
fi
mkdir -p "$OUT"
rm -f "$result.summary.json" "$result.measured.json"
ping_pids=()
if [ "$(bucket ls --recursive "lb/$S3_BUCKET" | wc -l)" != 0 ]; then
  echo "BUCKET IS NOT EMPTY: $S3_BUCKET" >&2
  exit 1
fi
trap clean_up EXIT

# Network latency during the whole run; the first packets also warm the paths up.
for host in "${nodes[@]}"; do
  ping -i 0.5 "$host" >"$result.ping-$host" &
  ping_pids+=($!)
done
case $topology in
  m3) start_monolithic ;;
  d3) start_distributed ;;
  *)
    echo "unknown topology: $topology" >&2
    exit 1
    ;;
esac
start_prometheus
wait_ready
sleep 8
if [ -n "${PRELOAD_MB:-}" ]; then preload; fi
if [ -n "${PROFILE:-}" ]; then
  profile &
  profile_pid=$!
fi
measure "$@"
if [ -n "${PROFILE:-}" ]; then wait "$profile_pid"; fi
python3 -I hostcheck.py "$name" # CPU steal, ping and the preloaded data
if [ -n "${VERIFY:-}" ]; then read_back; fi
# Keep the raw metrics of the run: a graceful stop writes everything to disk.
docker stop --time=30 "$run-prom" >/dev/null
docker cp -q "$run-prom:/prometheus" - | gzip >"$result.prometheus.tgz"
mv "$result.measured.json" "$result.summary.json"
echo "DONE $name"
