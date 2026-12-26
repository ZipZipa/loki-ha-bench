#!/bin/bash
# run.sh NAME TOPOLOGY(m1|m3|m6|d3) [generator flags]
# One run: start Loki, send logs and queries, save the numbers to out/NAME.*, remove everything that was started.
# Every topology gets 6 CPU and 3000 MiB in total and the same limits. suite.sh has the settings of the published runs.
set -eu
cd "$(dirname "$0")"; N=$1; T=$2; shift 2
RUN=lokibench-$$   # prefix and label of everything this run creates
IMG=grafana/loki:3.7.11@sha256:4c86f2ad5003304c8da84d29da2279b04eb999d716f8089c88e4fa4a44b0781e
PROM=prom/prometheus:v3.8.0@sha256:d936808bdea528155c0154a922cd42fd75716b8bb7ba302641350f9f3eaeba09
OUT=${OUT:-$PWD/out}; export OUT; mkdir -p "$OUT"; CFG="$OUT/$N.loki.yaml"
[ -x ./modebench ] && [ ./modebench -nt main.go ] || go build -o modebench .
ids(){ docker ps -aq --filter label=run=$RUN --filter label=role=loki; }
clean(){ docker ps -aq --filter label=run=$RUN | xargs docker rm -fv >/dev/null 2>&1 || true; docker volume rm $RUN-shared >/dev/null 2>&1 || true; docker network rm $RUN >/dev/null 2>&1 || true; }
trap clean EXIT
docker network create --label run=$RUN $RUN >/dev/null
docker volume create --label run=$RUN $RUN-shared >/dev/null
docker run --rm --user 0 -v $RUN-shared:/shared --entrypoint sh $PROM -c 'chmod 777 /shared'
docker run -d --name $RUN-prom --label run=$RUN --network $RUN -p 127.0.0.1:19091:9090 -v "$PWD/prometheus.yml:/etc/prometheus/prometheus.yml:ro" $PROM >/dev/null
cp loki.yaml "$CFG"
P=13200; PUSH=; QRY=
# GOSET=1: the Go settings of the Loki Helm chart (GOMEMLIMIT = 85% of the memory limit, GOGC=80)
goenv(){ [ -n "${GOSET:-}" ] || return 0; local m=${1%m}; echo "-e GOMEMLIMIT=$((m*85/100))MiB -e GOGC=80"; }
node(){ # name target rf extra-aliases role(p=push q=query)
 P=$((P+1))
 docker run -d --name $RUN-$1 --hostname $1 --label run=$RUN --label role=loki --network $RUN --network-alias bench-$1 --network-alias bench-metrics $4 -p 127.0.0.1:$P:3100 --cpus $CPUS --memory $MEM --memory-swap $MEM $(goenv $MEM) \
  -e RF=$3 -e QCONC=${QCONC:-4} -e TSDBPAR=${TSDBPAR:-128} -e BATCH=${BATCH:-50} -e FLUSH=${PRELOAD_MB:+true} -v $RUN-shared:/shared -v "$CFG:/etc/loki/bench.yaml:ro" $IMG -config.file=/etc/loki/bench.yaml -config.expand-env=true -target=$2 >/dev/null
 case $5 in *p*) PUSH=$PUSH,http://127.0.0.1:$P;; esac; case $5 in *q*) QRY=$QRY,http://127.0.0.1:$P;; esac; }
ready(){ local p i; for p in $(seq 13201 $P); do for i in $(seq 120); do curl -sf -m 2 http://127.0.0.1:$p/ready >/dev/null && break; [ $i = 120 ] && { echo "NOT READY: port $p"; for c in $(ids); do docker logs $c 2>&1 | tail -3; done; exit 1; }; sleep 1; done; done; }
S="--network-alias bench-seed"
case $T in
 m1) CPUS=6; MEM=3000m; node a1 all 1 "$S" pq;;
 m3|m6) CPUS=$((6/${T#m})); MEM=$((3000/${T#m}))m; for i in $(seq ${T#m}); do node a$i all 3 "$S" pq; done;;
 d3) { awk '{print} /^common:/{print "  compactor_grpc_address: \"bench-comp:9095\""}' loki.yaml; cat dist.yaml; } > "$CFG"
  CPUS=1; MEM=600m; for i in 1 2 3; do node ing$i ingester 3 "$S" -; done
  CPUS=0.5; MEM=150m; for i in 1 2; do node dist$i distributor 3 "" p; done
  CPUS=0.1; MEM=75m; node sched query-scheduler 3 "" -; CPUS=0.25; MEM=150m; node fe query-frontend 3 "" q
  CPUS=0.75; MEM=300m; for i in 1 2; do node qr$i querier 3 "" -; done
  CPUS=0.15; MEM=75m; node comp compactor 3 "" -;;
 *) echo "unknown topology $T"; exit 1;;
esac
ready; sleep 8
# PRELOAD_MB: push 5-hour-old data, then restart gracefully so that its chunks and index reach the shared storage
if [ -n "${PRELOAD_MB:-}" ]; then
 ./modebench -url ${PUSH#,} -hot 1 -hot-share 0.5 -streams 400 -steady-mb 0.1 -steady-s 1 -rate-mb 5 -backlog-mb $PRELOAD_MB -tail-s 1 -ts-offset 5h -seed 77 > "$OUT/$N.preload" 2>/dev/null
 ids | xargs docker stop -t 90 >/dev/null; ids | xargs docker start >/dev/null; ready; sleep 10
fi
# KILLNODE: SIGKILL one node 50 s after the start and start it again 30 s later
if [ -n "${KILLNODE:-}" ]; then ( sleep 50; docker kill $RUN-$KILLNODE >/dev/null; sleep 30; docker start $RUN-$KILLNODE >/dev/null ) & fi
./modebench -url ${PUSH#,} -query-url ${QRY#,} "$@" > "$OUT/$N.json" 2> "$OUT/$N.err" || { echo "GENERATOR FAILED"; tail -15 "$OUT/$N.err"; exit 1; }
sleep 3
docker inspect $(ids) --format '{{.Name}} oom={{.State.OOMKilled}} running={{.State.Running}}' | sed "s/$RUN-//" > "$OUT/$N.state"
python3 -I collect.py $N $T
# VERIFY: read every line back. The measurement is already saved; queriers get more memory so that the check can't kill them
if [ -n "${VERIFY:-}" ]; then
 for c in $(docker ps -a --filter label=run=$RUN --format '{{.Names}}' | grep -e '-qr[0-9]' || true); do docker update --memory 900m --memory-swap 900m $c >/dev/null; docker start $c >/dev/null; done
 sleep 5; ready; python3 -I verify.py $N ${QRY#,}
fi
