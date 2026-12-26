#!/usr/bin/env bash
# EXTRA TEST - Fragmentation: 2000-byte tasks (5 fragments each). The jitter makes
# fragments arrive out of order and the loss makes some fragments disappear.
# Linux / WSL2 only. Usage: sudo bash run_fragmentation_test.sh [number of runs, default 5]
set -e
cd "$(dirname "$0")"
RUNS=${1:-5}
SCENARIO=fragmentation

bash netlab.sh up
trap 'bash netlab.sh down' EXIT
echo "=== $SCENARIO: $RUNS runs, lab mode ==="
for run in $(seq 1 "$RUNS"); do
  bash netlab.sh clear
  ip netns exec rjdap-hub     tc qdisc add dev veth-hub root netem delay 10ms 8ms loss 2%
  ip netns exec rjdap-workers tc qdisc add dev veth-wrk root netem loss 2%
  python3 run_one.py $SCENARIO "$run" 2000
  bash netlab.sh stats > "../logs/$SCENARIO/run$run/netem_stats.txt"
done
python3 run_one.py $SCENARIO summary
