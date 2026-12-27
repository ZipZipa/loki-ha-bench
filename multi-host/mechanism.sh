#!/bin/bash
# The mechanism test from PROTOCOL.md (Amendments), in the order of order-mechanism.txt. Runs that already have a summary are skipped.
# Files of a failed attempt move to OUT/failed; the run is tried again after the others.
# Create a file named STOP to end the series after the current run.
set -uo pipefail
cd "$(dirname "$0")" || exit 1
export OUT=$PWD/mechanism-3.7.11 GOSET=1 VERIFY=1
mkdir -p "$OUT/failed"
{ date -Is; uname -r; docker version -f '{{.Server.Version}}'; cat hosts.env; sha256sum PROTOCOL.md order-mechanism.txt ./*.sh ./*.py ./*.yaml main.go modebench; } >>"$OUT/environment.txt"

load=(-hot 1 -hot-share 0.5 -steady-s 20 -tail-s 5 -query-delay-s 60 -streams 400 -steady-mb 0.4 -rate-mb 1.5
  -backlog-mb 270 -query-dur-s 120 -retry)
for attempt in 1 2; do
  while read -r name case setup seed <&3; do
    [ -e STOP ] && { echo "STOPPED"; exit 0; }
    [ -s "$OUT/$name.summary.json" ] && continue
    extra=() block= profile=
    case $case in
      UN) extra=(-uneven) ;;
      B128) block=131072 ;;
      PF) profile=1 ;;
    esac
    echo "$(date +%T) start $name, attempt $attempt"
    if ! BLOCK=$block PROFILE=$profile ./run.sh "$name" "$setup" "${load[@]}" -seed "$seed" ${extra[@]+"${extra[@]}"} </dev/null; then
      echo "FAILED $name, attempt $attempt"
      mkdir -p "$OUT/failed/$name-$attempt"
      mv "$OUT/$name".* "$OUT/failed/$name-$attempt/"
    fi
    sleep 20
  done 3<order-mechanism.txt
done
echo SERIES_END
