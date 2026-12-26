"""Shared code of all experiment scripts: start 1 hub + 4 workers, (optionally)
kill worker 1, record a pcap, check the result and save the measurements.

Two ways to run:
  normal mode  everything on 127.0.0.1. Works on Windows and Linux.
               The files go to logs_local/, so the recorded measurements in logs/
               are never mixed with runs from another computer.
  lab mode     Linux / WSL2 only, needs root. Files go to logs/ and pcaps/. The hub and the workers run in two
               separate network namespaces (see netlab.sh), so NETEM can be
               applied to one direction only and tcpdump sees only our traffic.
"""

import csv
import glob
import os
import platform
import shutil
import signal
import statistics
import subprocess
import sys
import time

TESTS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(TESTS)
SRC = os.path.join(ROOT, "src")
sys.path.insert(0, SRC)
from protocol import HEADER_SIZE, MAX_DATAGRAM, make_task_payload, solve  # noqa: E402

RUNS = 5           # every measurement is repeated 5 times
TASKS = 1000
WORKERS = 4
WINDOW = 4         # tasks a worker may hold at the same time
TASK_TIME_MS = 25  # every task lasts 25 ms (see README, "Why 25 ms?")
PORT = 9999
KILL_AT = 300      # crash test: kill worker 1 after this many registered results
RUN_LIMIT = 300    # seconds before a run is stopped and counted as FAIL

HUB_NS, WORKER_NS = "rjdap-hub", "rjdap-workers"  # names used in netlab.sh
HUB_IP = "10.18.0.1"                              # worker N has 10.18.0.(10+N)

COLUMNS = ["scenario", "run", "result", "tasks_completed", "total_completion_time",
           "reassigned_task_count", "duplicate_results_dropped",
           "worker_idle_time_ms", "duplicates_from_retransmission",
           "duplicates_from_second_worker", "duplicate_executions",
           "results_retransmitted", "results_given_up", "max_sends_of_one_result",
           "task_timeouts", "workers_marked_inactive", "wrong_results",
           "largest_datagram", "rejected_packets", "failed_checks"]


def logs_folder(scenario, lab):
    return os.path.join(ROOT, "logs" if lab else "logs_local", scenario)


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def wait_for(condition, seconds):
    """Check the condition every 10 ms. Returns False if it never became true."""
    end = time.time() + seconds
    while time.time() < end:
        if condition():
            return True
        time.sleep(0.01)
    return False


def file_contains(path, text):
    try:
        with open(path) as f:
            return text in f.read()
    except OSError:
        return False


def start_capture(pcap_file):
    os.makedirs(os.path.dirname(pcap_file), exist_ok=True)
    process = subprocess.Popen(
        ["ip", "netns", "exec", HUB_NS, "tcpdump", "-i", "veth-hub", "-U", "-Z", "root",
         "-w", pcap_file, "udp", "port", str(PORT)],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    process.stderr.readline()  # tcpdump prints one line when it is ready
    return process


def run_once(scenario, run, lab=False, kill_worker1=False, payload_size=0,
             tasks=TASKS, window=WINDOW):
    """Run one complete experiment. Returns the measurements as a dict."""
    folder = logs_folder(scenario, lab)
    if run == 1:  # a new series of runs: remove the files of the old series
        shutil.rmtree(folder, ignore_errors=True)
        if lab:
            shutil.rmtree(os.path.join(ROOT, "pcaps", scenario), ignore_errors=True)
    log_dir = os.path.join(folder, f"run{run}")
    shutil.rmtree(log_dir, ignore_errors=True)
    os.makedirs(log_dir, exist_ok=True)
    host = HUB_IP if lab else "127.0.0.1"
    started = time.strftime("%Y-%m-%d %H:%M:%S")

    server_cmd = [sys.executable, "-u", os.path.join(SRC, "server.py"), "--host", host,
                  "--port", str(PORT), "--tasks", str(tasks), "--workers", str(WORKERS),
                  "--window", str(window), "--payload-size", str(payload_size),
                  "--log-dir", log_dir]
    if lab:
        server_cmd = ["ip", "netns", "exec", HUB_NS] + server_cmd

    def worker_cmd(number):
        cmd = [sys.executable, "-u", os.path.join(SRC, "client.py"), "--host", host,
               "--port", str(PORT), "--task-time-ms", str(TASK_TIME_MS),
               "--log-dir", log_dir]
        if lab:
            cmd = (["ip", "netns", "exec", WORKER_NS] + cmd
                   + ["--bind-ip", f"10.18.0.{10 + number}"])
        return cmd

    outputs, workers, capture, killed_at = [], [], None, None

    def start(cmd, name):
        outputs.append(open(os.path.join(log_dir, name), "w"))
        return subprocess.Popen(cmd, stdout=outputs[-1], stderr=subprocess.STDOUT)

    if lab:
        capture = start_capture(os.path.join(ROOT, "pcaps", scenario, f"run{run}.pcap"))
    server_output = os.path.join(log_dir, "server_output.txt")
    server = start(server_cmd, "server_output.txt")
    try:
        wait_for(lambda: file_contains(server_output, "listening"), 20)
        # Start the workers one by one, so process N always gets Worker_ID N.
        for number in range(1, WORKERS + 1):
            workers.append(start(worker_cmd(number), f"worker{number}_output.txt"))
            joined = os.path.join(log_dir, f"worker{number}.csv")
            if not wait_for(lambda: os.path.exists(joined), 60):
                raise TimeoutError(f"worker {number} could not join")
        if kill_worker1:
            line = f"{KILL_AT}/{tasks} tasks completed"
            if wait_for(lambda: file_contains(server_output, line), RUN_LIMIT):
                workers[0].kill()  # SIGKILL on Linux, TerminateProcess on Windows
                killed_at = time.time()
        server.wait(timeout=RUN_LIMIT)
        for worker in workers:
            worker.wait(timeout=15)
    except (subprocess.TimeoutExpired, TimeoutError) as error:
        print("  problem:", error)
    finally:
        for process in [server] + workers:
            if process.poll() is None:
                process.kill()
                process.wait()
                process.returncode = "stopped by the test script"
        if capture:
            time.sleep(0.3)
            capture.send_signal(signal.SIGINT)
            capture.wait()
        for output in outputs:
            output.close()

    row = check_run(scenario, run, log_dir, server, workers, killed_at, tasks,
                    payload_size)
    with open(os.path.join(log_dir, "run_info.txt"), "w") as f:
        f.write(f"scenario      {scenario}, run {run}\nstarted       {started}\n"
                f"platform      {platform.platform()}\n"
                f"python        {platform.python_version()}\n"
                f"mode          {'network namespaces (lab)' if lab else 'localhost'}\n"
                f"server        {' '.join(server_cmd)}\n"
                f"worker 1      {' '.join(worker_cmd(1))}\n"
                f"exit codes    server {server.returncode}, workers "
                f"{[w.returncode for w in workers]}\n")
        if killed_at:
            f.write(f"worker 1 was killed at {killed_at:.6f}\n")
    save_row(folder, row)
    print(f"Run {run}: {row['result']}  completed={row['tasks_completed']}/{tasks}  "
          f"time={row['total_completion_time']} s  "
          f"reassigned={row['reassigned_task_count']}  "
          f"duplicates_dropped={row['duplicate_results_dropped']}  "
          f"idle={row['worker_idle_time_ms']} ms"
          + (f"  FAILED: {row['failed_checks']}" if row["failed_checks"] else ""),
          flush=True)
    return row


def check_run(scenario, run, log_dir, server, workers, killed_at, tasks, payload_size):
    """Read the log files of one run, check them and build the measurement row."""
    summary = (read_csv(os.path.join(log_dir, "summary.csv")) or [{}])[0]
    results = read_csv(os.path.join(log_dir, "results.csv"))
    events = read_csv(os.path.join(log_dir, "events.csv"))
    stats = [r for path in sorted(glob.glob(os.path.join(log_dir, "worker*_stats.csv")))
             for r in read_csv(path)]
    executions = {n: read_csv(os.path.join(log_dir, f"worker{n}_tasks.csv"))
                  for n in range(1, WORKERS + 1)}
    executed_ids = [e["task_id"] for rows in executions.values() for e in rows]

    # How often was the same result sent? Proves there is no endless retransmission.
    sends = {}
    for n in range(1, WORKERS + 1):
        for packet in read_csv(os.path.join(log_dir, f"worker{n}.csv")):
            if packet["direction"] == "TX" and packet["type"] == "TASK_RESULT":
                key = (n, packet["task_id"], packet["attempt"])
                sends[key] = sends.get(key, 0) + 1
    largest = max((int(p["payload_len"]) + HEADER_SIZE
                   for p in read_csv(os.path.join(log_dir, "server.csv"))
                   if not p["type"].startswith("INVALID")), default=0)

    # Recompute every task here and compare it with the registered result.
    wrong = sum(r["result"] != solve(make_task_payload(int(r["task_id"]), payload_size))
                .decode() for r in results)

    def total(name):
        return sum(int(s[name]) for s in stats)

    row = {
        "scenario": scenario, "run": run,
        "tasks_completed": int(summary.get("tasks_completed", 0)),
        "total_completion_time": float(summary.get("total_completion_time", 0)),
        "reassigned_task_count": int(summary.get("reassigned_task_count", 0)),
        "duplicate_results_dropped": int(summary.get("duplicate_results_dropped", 0)),
        # average over the workers that finished (a killed worker cannot report)
        "worker_idle_time_ms": round(statistics.mean(
            float(s["worker_idle_time_ms"]) for s in stats), 1) if stats else "",
        "duplicates_from_retransmission":
            int(summary.get("duplicates_from_retransmission", 0)),
        "duplicates_from_second_worker":
            int(summary.get("duplicates_from_second_worker", 0)),
        "duplicate_executions": len(executed_ids) - len(set(executed_ids)),
        "results_retransmitted": total("results_retransmitted"),
        "results_given_up": total("results_given_up"),
        "max_sends_of_one_result": max(sends.values(), default=0),
        "task_timeouts": int(summary.get("task_timeouts", 0)),
        "workers_marked_inactive": int(summary.get("workers_marked_inactive", 0)),
        "wrong_results": wrong,
        "largest_datagram": largest,
        "rejected_packets": int(summary.get("rejected_packets", 0)),
    }

    # ---- checks for every scenario
    survivors = workers[1:] if killed_at else workers
    checks = {
        "server finished": server.returncode == 0,
        "all tasks completed": row["tasks_completed"] == tasks,
        "every task registered exactly once":
            sorted(int(r["task_id"]) for r in results) == list(range(1, tasks + 1)),
        "all results correct": wrong == 0,
        "workers finished without a crash": len(workers) == WORKERS
            and all(w.returncode == 0 for w in survivors),
        "a result is sent at most 5 times": row["max_sends_of_one_result"] <= 5,
        "datagrams are at most 512 bytes": 0 < largest <= MAX_DATAGRAM,
    }
    # ---- checks for one scenario
    if scenario == "baseline":
        checks["zero duplicate executions"] = row["duplicate_executions"] == 0
        checks["zero duplicate results"] = row["duplicate_results_dropped"] == 0
        checks["no reassignment"] = row["reassigned_task_count"] == 0
    if scenario == "worker_crash":
        checks["worker 1 was killed"] = (killed_at is not None
                                         and workers[0].returncode not in (0, None))
        checks["server detected the crash"] = any(
            e["event"] == "worker_inactive" and e["worker_id"] == "1" for e in events)
        checks["tasks were reassigned"] = row["reassigned_task_count"] > 0
        checks["workers 2, 3 and 4 continued"] = killed_at is not None and all(
            any(float(e["started"]) > killed_at for e in executions[n]) for n in (2, 3, 4))
    if scenario == "severe_loss":
        checks["results were retransmitted"] = row["results_retransmitted"] > 0
        checks["duplicate suppression was used"] = row["duplicate_results_dropped"] > 0
    if payload_size:
        checks["all tasks were reassembled"] = total("tasks_reassembled") >= tasks

    failed = [name for name, ok in checks.items() if not ok]
    row["result"] = "FAIL" if failed else "PASS"
    row["failed_checks"] = "; ".join(failed)
    return row


def save_row(folder, row):
    """Add (or replace) the row of this run in <scenario>/measurements.csv."""
    path = os.path.join(folder, "measurements.csv")
    rows = [r for r in read_csv(path) if r["run"] != str(row["run"])] + [row]
    rows.sort(key=lambda r: int(r["run"]))
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, COLUMNS)
        writer.writeheader()
        writer.writerows(rows)


def print_summary(scenario, lab):
    """Print min / median / max of the four metrics. Returns True if all passed."""
    rows = read_csv(os.path.join(logs_folder(scenario, lab), "measurements.csv"))
    print(f"\n{scenario}: {sum(r['result'] == 'PASS' for r in rows)}/{len(rows)} runs passed")
    for metric in ("total_completion_time", "reassigned_task_count",
                   "duplicate_results_dropped", "worker_idle_time_ms"):
        values = [float(r[metric]) for r in rows if r[metric] != ""]
        if values:
            print(f"  {metric:<27} min={min(values):<10g} "
                  f"median={statistics.median(values):<10g} max={max(values):g}")
    return bool(rows) and all(r["result"] == "PASS" for r in rows)


def netlab(command):
    subprocess.run(["bash", os.path.join(TESTS, "netlab.sh"), command], check=True)


def run_scenario(scenario, runs, lab, **options):
    """Run one scenario without NETEM several times (baseline and worker crash)."""
    print(f"=== {scenario}: {runs} runs, {'lab mode' if lab else 'localhost mode'} ===")
    if lab:
        netlab("up")
    try:
        for run in range(1, runs + 1):
            run_once(scenario, run, lab, **options)
    finally:
        if lab:
            netlab("down")
    return print_summary(scenario, lab)
