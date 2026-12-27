#!/bin/bash
# Two trial runs with the parameters of the main series.
cd "$(dirname "$0")" || exit 1
export OUT=$PWD/pilot GOSET=1 VERIFY=1
load=(-hot 1 -hot-share 0.5 -steady-s 20 -tail-s 5 -query-delay-s 60 -streams 400 -steady-mb 0.4 -rate-mb 1.5
  -backlog-mb 270 -query-dur-s 120 -query-rate 75 -retry -seed 1)
./run.sh P-OB-m3 m3 "${load[@]}"
PRELOAD_MB=200 ./run.sh P-OH-d3 d3 "${load[@]}" -query-from 5h50m -query-to 4h50m
echo PILOT_END
