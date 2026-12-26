#!/usr/bin/env bash
# EXTRA TEST - the same experiment with 5% and 20% loss (both directions).
# Together with the baseline (0%) and severe_loss (10%) it gives the points of the
# "Packet Loss" graphs.
# Linux / WSL2 only. Usage: sudo bash run_loss_sweep.sh [number of runs, default 5]
set -e
cd "$(dirname "$0")"
RUNS=${1:-5}

bash netlab.sh up
trap 'bash netlab.sh down' EXIT
for percent in 5 20; do
  SCENARIO=loss_sweep/loss_$percent
  echo "=== $SCENARIO: $RUNS runs, lab mode ==="
  for run in $(seq 1 "$RUNS"); do
    bash netlab.sh clear
    ip netns exec rjdap-hub     tc qdisc add dev veth-hub root netem loss $percent%
    ip netns exec rjdap-workers tc qdisc add dev veth-wrk root netem loss $percent%
    python3 run_one.py $SCENARIO "$run"
    bash netlab.sh stats > "../logs/$SCENARIO/run$run/netem_stats.txt"
  done
  python3 run_one.py $SCENARIO summary
done
