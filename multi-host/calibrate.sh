#!/bin/bash
# Find a query rate that both modes can serve on these hosts. Old data, the heavier case for queriers.
# Rule, fixed before the runs: the highest rate at which every query of both modes succeeds.
cd "$(dirname "$0")" || exit 1
export OUT=$PWD/calibration GOSET=1 VERIFY=1 PRELOAD_MB=200
load=(-hot 1 -hot-share 0.5 -steady-s 20 -tail-s 5 -query-delay-s 60 -streams 400 -steady-mb 0.4 -rate-mb 1.5
  -backlog-mb 270 -query-dur-s 120 -retry -seed 1 -query-from 5h50m -query-to 4h50m)
for rate in ${RATES:-15 30}; do
  for setup in d3 m3; do
    ./run.sh "C$rate-OH-$setup" "$setup" "${load[@]}" -query-rate "$rate" || echo "FAILED C$rate-OH-$setup"
  done
done
echo CALIBRATION_END
