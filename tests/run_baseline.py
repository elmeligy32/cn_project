"""TEST 1 - Baseline (LAN): 1 hub + 4 workers, 1000 tasks, no impairment.

PASS means: all 1000 tasks completed, every result correct, zero duplicate
executions and zero duplicate results.

  python run_baseline.py             localhost, Windows or Linux
  sudo python3 run_baseline.py --lab Linux / WSL2, with pcap capture
"""

import argparse
import sys

from common import RUNS, run_scenario

parser = argparse.ArgumentParser()
parser.add_argument("--runs", type=int, default=RUNS)
parser.add_argument("--lab", action="store_true")
args = parser.parse_args()
sys.exit(0 if run_scenario("baseline", args.runs, args.lab) else 1)
