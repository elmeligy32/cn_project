"""Helper of the .sh scripts: run ONE experiment in the lab network, after the
script has switched NETEM on.

  python3 run_one.py <scenario> <run number> [payload size]
  python3 run_one.py <scenario> summary
"""

import sys

from common import print_summary, run_once

scenario, run = sys.argv[1], sys.argv[2]
if run == "summary":
    sys.exit(0 if print_summary(scenario, lab=True) else 1)
size = int(sys.argv[3]) if len(sys.argv) > 3 else 0
run_once(scenario, int(run), lab=True, payload_size=size)
