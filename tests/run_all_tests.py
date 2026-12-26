"""Run everything: feature tests, the 4 required scenarios and the extra tests.

  python run_all_tests.py              Windows: feature tests, baseline, worker crash.
                                       The NETEM scenarios are reported as NOT RUN.
  sudo python3 run_all_tests.py        Linux / WSL2 with NETEM: everything + pcaps.
  ... --runs 5                         repetitions of every scenario (default 5)
"""

import argparse
import os
import subprocess
import sys

from common import RUNS, TESTS

parser = argparse.ArgumentParser()
parser.add_argument("--runs", type=int, default=RUNS)
runs = str(parser.parse_args().runs)


def run(*command):
    return subprocess.run(command, cwd=TESTS).returncode == 0


def netem_works():
    if os.name == "nt" or os.geteuid() != 0:
        return False
    return run("bash", "netlab.sh", "check")


lab = netem_works()
report = {"feature tests": run(sys.executable, "test_features.py")}
extra = ["--lab"] if lab else []
report["TEST 1 baseline"] = run(sys.executable, "run_baseline.py", "--runs", runs, *extra)
report["TEST 2 worker crash"] = run(sys.executable, "run_crash_test.py", "--runs", runs,
                                    *extra)
for name, script in [("TEST 3 severe loss 10%", "run_loss_test.sh"),
                     ("TEST 4 delayed ACKs 150 ms", "run_delay_test.sh"),
                     ("extra: loss sweep 5% / 20%", "run_loss_sweep.sh"),
                     ("extra: fragmentation", "run_fragmentation_test.sh")]:
    report[name] = run("bash", script, runs) if lab else None

print("\n================ FINAL REPORT ================")
for name, passed in report.items():
    text = {True: "PASS", False: "FAIL",
            None: "NOT RUN (needs Linux/WSL2, sudo and NETEM)"}[passed]
    print(f"{name:<30} {text}")
print("Next step: python make_graphs.py" if lab else
      "The files of these runs are in logs_local/")
sys.exit(1 if False in report.values() else 0)
