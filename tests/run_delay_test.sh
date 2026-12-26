#!/usr/bin/env bash
# TEST 4 - Delayed ACKs: NETEM delays every packet the SERVER sends by 150 ms.
# Linux / WSL2 only. Usage: sudo bash run_delay_test.sh [number of runs, default 5]
set -e
cd "$(dirname "$0")"
RUNS=${1:-5}
SCENARIO=delayed_acks

bash netlab.sh up
trap 'bash netlab.sh down' EXIT
echo "=== $SCENARIO: $RUNS runs, lab mode ==="
for run in $(seq 1 "$RUNS"); do
  bash netlab.sh clear
  ip netns exec rjdap-hub     tc qdisc add dev veth-hub root netem delay 150ms
  python3 run_one.py $SCENARIO "$run"
  bash netlab.sh stats > "../logs/$SCENARIO/run$run/netem_stats.txt"
done
python3 run_one.py $SCENARIO summary
