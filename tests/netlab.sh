#!/usr/bin/env bash
# Builds a small virtual network inside Linux / WSL2 (needs root):
#
#   namespace rjdap-hub                      namespace rjdap-workers
#   +--------------------+   virtual cable   +-------------------------------+
#   | server  10.18.0.1  |veth-hub --veth-wrk| workers 10.18.0.11 ... .14    |
#   +--------------------+                   +-------------------------------+
#
# NETEM on veth-hub changes only the packets the SERVER sends.
# NETEM on veth-wrk changes only the packets the WORKERS send.
#
# Usage: sudo bash netlab.sh check | up | clear | stats | down
set -e
HUB="ip netns exec rjdap-hub"
WRK="ip netns exec rjdap-workers"

if [ "$(id -u)" != 0 ]; then echo "Please run this with sudo."; exit 1; fi

case "$1" in
  up)
    for tool in ip tc tcpdump; do
      command -v $tool >/dev/null || { echo "Missing tool: $tool (sudo apt install iproute2 tcpdump)"; exit 1; }
    done
    modprobe veth 2>/dev/null || true       # kernel modules (no error if built in)
    modprobe sch_netem 2>/dev/null || true
    ip netns del rjdap-hub 2>/dev/null || true
    ip netns del rjdap-workers 2>/dev/null || true
    ip netns add rjdap-hub
    ip netns add rjdap-workers
    ip link add veth-hub netns rjdap-hub type veth peer name veth-wrk netns rjdap-workers
    $HUB ip addr add 10.18.0.1/24 dev veth-hub
    for i in 11 12 13 14; do $WRK ip addr add 10.18.0.$i/24 dev veth-wrk; done
    $HUB ip link set lo up;  $HUB ip link set veth-hub up
    $WRK ip link set lo up;  $WRK ip link set veth-wrk up
    ;;
  clear)  # remove all NETEM rules
    $HUB tc qdisc del dev veth-hub root 2>/dev/null || true
    $WRK tc qdisc del dev veth-wrk root 2>/dev/null || true
    ;;
  stats)  # show the active rules and how many packets NETEM dropped
    echo "server side (veth-hub):";  $HUB tc -s qdisc show dev veth-hub
    echo "workers side (veth-wrk):"; $WRK tc -s qdisc show dev veth-wrk
    ;;
  check)  # can this kernel run NETEM? (also tests ip, tc and tcpdump)
    bash "$0" up
    if $HUB tc qdisc add dev veth-hub root netem loss 10%; then RESULT=0; else RESULT=1; fi
    bash "$0" down
    [ $RESULT = 0 ] && echo "NETEM works." || echo "NETEM is not available in this kernel."
    exit $RESULT
    ;;
  down)
    ip netns del rjdap-hub 2>/dev/null || true
    ip netns del rjdap-workers 2>/dev/null || true
    ;;
  *) echo "Usage: sudo bash netlab.sh check | up | clear | stats | down"; exit 1 ;;
esac
