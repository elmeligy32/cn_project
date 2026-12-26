"""TEST 2 - Worker crash: the script kills worker 1 after 300 registered results.

PASS means: the server marked worker 1 INACTIVE, its unfinished tasks were
reassigned, workers 2, 3 and 4 continued and all 1000 tasks completed.

  python run_crash_test.py             localhost, Windows or Linux
  sudo python3 run_crash_test.py --lab Linux / WSL2, with pcap capture
"""

import argparse
import sys

from common import RUNS, run_scenario

parser = argparse.ArgumentParser()
parser.add_argument("--runs", type=int, default=RUNS)
parser.add_argument("--lab", action="store_true")
args = parser.parse_args()
sys.exit(0 if run_scenario("worker_crash", args.runs, args.lab, kill_worker1=True) else 1)
