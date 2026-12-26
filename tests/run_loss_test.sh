#!/usr/bin/env bash
# TEST 3 - Severe packet loss: NETEM drops 10% of the packets in BOTH directions.
# Linux / WSL2 only. Usage: sudo bash run_loss_test.sh [number of runs, default 5]
set -e
cd "$(dirname "$0")"
RUNS=${1:-5}
SCENARIO=severe_loss

bash netlab.sh up
trap 'bash netlab.sh down' EXIT
echo "=== $SCENARIO: $RUNS runs, lab mode ==="
for run in $(seq 1 "$RUNS"); do
  bash netlab.sh clear
  ip netns exec rjdap-hub     tc qdisc add dev veth-hub root netem loss 10%
  ip netns exec rjdap-workers tc qdisc add dev veth-wrk root netem loss 10%
  python3 run_one.py $SCENARIO "$run"
  bash netlab.sh stats > "../logs/$SCENARIO/run$run/netem_stats.txt"
done
python3 run_one.py $SCENARIO summary
