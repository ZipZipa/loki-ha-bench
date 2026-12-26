#!/bin/bash
# suite.sh main|oom-pairs|stress|replica-kill   Repeats a published series, 3 runs per case. Finished runs in out/ are skipped.
set -u; cd "$(dirname "$0")"; OUT=${OUT:-$PWD/out}; export OUT; F=0
r(){ [ -s "$OUT/$1.summary.json" ] && return; ./run.sh "$@" || { echo "FAILED $1"; F=1; }; }
C="-hot 1 -hot-share 0.5 -steady-s 20 -tail-s 5 -query-delay-s 60"
B="$C -streams 400 -steady-mb 0.4 -rate-mb 1.5"; OLD="-query-from 5h50m -query-to 4h50m"
case ${1:-} in
main) # 75 queries per minute, whatever the response time. OB = queries over recent data, OH = over 5-hour-old data
 export GOSET=1 VERIFY=1; L="$B -backlog-mb 270 -query-dur-s 120 -query-rate 75 -retry"; O=(m1 m3 m6 d3)
 for i in 1 2 3; do for k in 0 1 2 3; do t=${O[$(((k+i-1)%4))]}
  r OB-$t-$i $t $L -seed $i; PRELOAD_MB=200 r OH-$t-$i $t $L $OLD -seed $i; done; done;;
oom-pairs) # parallel queries, each worker waits for its answer. Without Go settings, then with them (go-)
 L="$B -backlog-mb 180 -query-dur-s 60"
 for g in "" 1; do export GOSET=$g; p=${g:+go-}; for i in 1 2 3; do
  for t in m1 m3 m6 d3; do r ${p}B-q8-$t-$i $t $L -query-conc 8 -seed $i; PRELOAD_MB=200 r ${p}H-q8-$t-$i $t $L $OLD -query-conc 8 -seed $i; done
  for t in m3 m6 d3; do r ${p}B-q2-$t-$i $t $L -query-conc 2 -seed $i; done
  QCONC=2 TSDBPAR=4 BATCH=10 r ${p}GB-all-m3-$i m3 $L -query-conc 8 -seed $i; done; done;;
stress) # more data: the replicas are about 80% full before the queries start
 L="$C -rate-mb 4 -backlog-mb 480 -query-dur-s 60 -query-conc 8"
 for g in "" 1; do export GOSET=$g; for i in 1 2 3; do for t in m1 m3; do r ${g:+go-}A-$t-$i $t $L -seed $i; done; done; done;;
replica-kill) # one node gets SIGKILL under write load, no queries
 for i in 1 2 3; do KILLNODE=a2 r K-m3-$i m3 $B -backlog-mb 180 -retry -seed $i; KILLNODE=ing2 r K-d3-$i d3 $B -backlog-mb 180 -retry -seed $i; done;;
*) sed -n 2p "$0"; exit 1;;
esac
exit $F
