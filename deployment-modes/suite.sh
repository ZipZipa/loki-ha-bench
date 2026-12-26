#!/bin/bash
# Repeat a published series, 3 runs per case.
#
# Usage: suite.sh main|oom-pairs|stress|replica-kill
#
# A run is skipped only if OUT/NAME.summary.json exists, that is, if it finished and passed all
# its checks. Failed runs are repeated the next time. The exit code is 1 if any run failed.
set -uo pipefail
cd "$(dirname "$0")" || exit 1
export OUT=${OUT:-$PWD/out}
failed=0

# bench NAME TOPOLOGY [generator flags]
bench() {
  if [ -s "$OUT/$1.summary.json" ]; then
    echo "skip $1: already done"
  elif ! ./run.sh "$@"; then
    echo "FAILED $1" >&2
    failed=1
  fi
}

# Generator flags shared by the series.
common=(-hot 1 -hot-share 0.5 -steady-s 20 -tail-s 5 -query-delay-s 60)
light=("${common[@]}" -streams 400 -steady-mb 0.4 -rate-mb 1.5)
old_data=(-query-from 5h50m -query-to 4h50m)

# 75 queries per minute, whatever the response time.
# OB: queries over recent data, OH: over 5-hour-old data. The order of setups rotates.
main_series() {
  local load=("${light[@]}" -backlog-mb 270 -query-dur-s 120 -query-rate 75 -retry)
  local setups=(m1 m3 m6 d3) i k setup
  export GOSET=1 VERIFY=1
  for i in 1 2 3; do
    for k in 0 1 2 3; do
      setup=${setups[$(((k + i - 1) % 4))]}
      bench "OB-$setup-$i" "$setup" "${load[@]}" -seed "$i"
      PRELOAD_MB=200 bench "OH-$setup-$i" "$setup" "${load[@]}" "${old_data[@]}" -seed "$i"
    done
  done
}

# Parallel queries, each worker waits for its answer. Without the Go settings, then with them (go-).
oom_pairs() {
  local load=("${light[@]}" -backlog-mb 180 -query-dur-s 60) go prefix setup i
  for go in "" 1; do
    export GOSET=$go
    prefix=${go:+go-}
    for i in 1 2 3; do
      for setup in m1 m3 m6 d3; do
        bench "${prefix}B-q8-$setup-$i" "$setup" "${load[@]}" -query-conc 8 -seed "$i"
        PRELOAD_MB=200 bench "${prefix}H-q8-$setup-$i" "$setup" \
          "${load[@]}" "${old_data[@]}" -query-conc 8 -seed "$i"
      done
      for setup in m3 m6 d3; do
        bench "${prefix}B-q2-$setup-$i" "$setup" "${load[@]}" -query-conc 2 -seed "$i"
      done
      QCONC=2 TSDBPAR=4 BATCH=10 bench "${prefix}GB-all-m3-$i" m3 \
        "${load[@]}" -query-conc 8 -seed "$i"
    done
  done
}

# More data: the 3 replicas are about 80% full before the queries start.
stress() {
  local load=("${common[@]}" -rate-mb 4 -backlog-mb 480 -query-dur-s 60 -query-conc 8)
  local go setup i
  for go in "" 1; do
    export GOSET=$go
    for i in 1 2 3; do
      for setup in m1 m3; do
        bench "${go:+go-}A-$setup-$i" "$setup" "${load[@]}" -seed "$i"
      done
    done
  done
}

# One node gets SIGKILL under write load, no queries.
replica_kill() {
  local load=("${light[@]}" -backlog-mb 180 -retry) i
  for i in 1 2 3; do
    KILLNODE=a2 bench "K-m3-$i" m3 "${load[@]}" -seed "$i"
    KILLNODE=ing2 bench "K-d3-$i" d3 "${load[@]}" -seed "$i"
  done
}

case ${1:-} in
  main) main_series ;;
  oom-pairs) oom_pairs ;;
  stress) stress ;;
  replica-kill) replica_kill ;;
  *)
    sed -n '4p' "$0"
    exit 1
    ;;
esac
exit "$failed"
