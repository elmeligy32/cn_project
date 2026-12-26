"""RJDAP Worker Node (client).

Joins the Command Hub, then repeats: receive a task, compute it, send the
result, wait for the ACK. If the ACK does not come, the result is sent again.

New in Phase 2: the worker has two threads, so it can talk while it computes.

  Network thread: receives packets, sends a HEARTBEAT every 0.1 s and
                  retransmits results that have no ACK yet.
  Main thread:    takes the next task from the queue, computes it and sends the
                  result the first time.

The main thread never waits for an ACK, so heartbeats and retransmissions keep
working even during a long computation.
"""

import argparse
import csv
import os
import queue
import socket
import threading
import time

from protocol import (ACK_RESULT, HEARTBEAT, HEARTBEAT_INTERVAL, STOP_TASK_ID,
                      TASK_DISPATCH, TASK_RESULT, WORKER_JOIN, PacketLog,
                      Reassembler, TimeoutEstimator, make_packet, parse_packet,
                      receive, solve)

JOIN_RETRY = 1.0     # seconds between two WORKER_JOIN messages
ACK_TIMEOUT = 1.0    # first ACK timeout, used before anything was measured
ACK_TIMEOUT_MIN = 0.2
ACK_TIMEOUT_MAX = 2.0
MAX_TRIES = 5        # a result is sent at most this many times
HUB_TIMEOUT = 10.0   # the worker stops if the hub is silent for this long


class WorkerNode:
    def __init__(self, args):
        self.args = args
        self.server = (args.host, args.port)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((args.bind_ip, args.bind_port))
        self.worker_id = None
        self.log = None

        self.tasks = queue.Queue()  # tasks waiting to be computed
        self.accepted = set()       # Task_IDs already put in the queue
        self.answers = {}           # Task_ID -> answer (never compute a task twice)
        self.pending = {}           # Task_ID -> result that is waiting for its ACK
        self.lock = threading.Lock()         # protects accepted, answers, pending
        self.stopping = threading.Event()
        self.reassembler = Reassembler()
        self.ack_timeout = TimeoutEstimator(ACK_TIMEOUT, ACK_TIMEOUT_MIN,
                                            ACK_TIMEOUT_MAX)
        self.last_heard = None      # last time we received anything from the hub

        # measurements
        self.first_task_at = None
        self.stopped_at = None
        self.compute_time = 0.0
        self.executed = 0
        self.stats = dict.fromkeys(
            ["results_retransmitted", "results_given_up", "heartbeats_sent",
             "repeated_dispatches"], 0)

    def send(self, packet):
        try:
            self.sock.sendto(packet, self.server)
        except OSError as error:
            print("send failed:", error, flush=True)  # the retransmission will repeat it
            return
        self.log.log("TX", self.server, packet)

    # ------------------------------------------------------------ INIT
    def join(self):
        """Send WORKER_JOIN until the server replies with our Worker_ID."""
        packet = make_packet(WORKER_JOIN, epoch=self.args.epoch)
        self.sock.settimeout(0.1)
        sent_times = []
        while self.worker_id is None:
            self.sock.sendto(packet, self.server)
            sent_times.append(time.time())
            wait_until = time.perf_counter() + JOIN_RETRY
            while time.perf_counter() < wait_until:
                data, _ = receive(self.sock)
                reply = parse_packet(data) if data else None
                if (reply and reply["type"] == WORKER_JOIN
                        and reply["epoch"] == self.args.epoch):
                    self.worker_id = reply["worker_id"]
                    break
                if data is None:
                    time.sleep(0.01)
        # The log files are named after the Worker_ID, so they are opened now.
        name = f"worker{self.worker_id}"
        self.log = PacketLog(name, self.args.log_dir)
        for when in sent_times:
            self.log.log("TX", self.server, packet, when)
        self.log.log("RX", self.server, data)
        self.execution_file = open(
            os.path.join(self.args.log_dir, name + "_tasks.csv"), "w", newline="",
            buffering=1)
        self.execution_log = csv.writer(self.execution_file)
        self.execution_log.writerow(["task_id", "attempt", "started", "finished",
                                     "payload_bytes", "answer"])
        self.last_heard = time.perf_counter()
        print(f"Joined the hub as worker {self.worker_id}", flush=True)

    # ------------------------------------------------------------ network thread
    def network_loop(self):
        self.sock.settimeout(0.02)
        next_heartbeat = time.perf_counter()
        while not self.stopping.is_set():
            data, _ = receive(self.sock)
            now = time.perf_counter()
            if data is not None:
                self.handle(data, now)
            if now >= next_heartbeat:
                self.send(make_packet(HEARTBEAT, worker_id=self.worker_id,
                                      epoch=self.args.epoch))
                self.stats["heartbeats_sent"] += 1
                next_heartbeat = now + HEARTBEAT_INTERVAL
            self.retransmit(now)
            for task_id, missing in self.reassembler.drop_incomplete():
                print(f"Task {task_id}: fragments {missing} never arrived", flush=True)
            if now - self.last_heard > HUB_TIMEOUT:
                print(f"No packet from the hub for {HUB_TIMEOUT:.0f} s, stopping",
                      flush=True)
                self.stop(now)

    def stop(self, now):
        self.stopped_at = now
        self.stopping.set()
        self.tasks.put(None)  # wakes up the main thread

    def handle(self, data, now):
        self.log.log("RX", self.server, data)
        p = parse_packet(data)
        if (p is None or p["worker_id"] != self.worker_id
                or p["epoch"] != self.args.epoch):
            return  # damaged, or not meant for this worker session
        self.last_heard = now
        if p["type"] == TASK_DISPATCH and p["task_id"] == STOP_TASK_ID:
            self.stop(now)
        elif p["type"] == TASK_DISPATCH:
            payload = self.reassembler.add(p)
            if payload is not None:  # None: some fragments are still missing
                self.accept_task(p["task_id"], p["attempt"], payload, now)
        elif p["type"] == ACK_RESULT:
            with self.lock:
                result = self.pending.pop(p["task_id"], None)
            # Measure the ACK delay only if the result was sent once. After a
            # retransmission we cannot know which copy was acknowledged.
            if result is not None and result["tries"] == 1:
                self.ack_timeout.add_sample(now - result["sent_at"])

    def accept_task(self, task_id, attempt, payload, now):
        if self.first_task_at is None:
            self.first_task_at = now
        with self.lock:
            answer = self.answers.get(task_id)
            is_new = task_id not in self.accepted
            self.accepted.add(task_id)
        if is_new:
            self.tasks.put((task_id, attempt, payload))
            return
        # We already have this task: never compute it a second time.
        self.stats["repeated_dispatches"] += 1
        if answer is not None:
            self.send_result(task_id, attempt, answer)

    def retransmit(self, now):
        """Send results again whose ACK did not arrive in time."""
        again = []
        with self.lock:
            for task_id, result in list(self.pending.items()):
                if now < result["next_try"]:
                    continue
                if result["tries"] >= MAX_TRIES:
                    # Stop here. If the server never got the result, its own task
                    # timeout gives the task to another worker.
                    del self.pending[task_id]
                    self.stats["results_given_up"] += 1
                    continue
                result["tries"] += 1
                result["wait"] = min(result["wait"] * 2, ACK_TIMEOUT_MAX)
                result["next_try"] = now + result["wait"]
                again.append(result["packet"])
        for packet in again:
            self.stats["results_retransmitted"] += 1
            self.send(packet)

    # ------------------------------------------------------------ main thread
    def send_result(self, task_id, attempt, answer):
        packet = make_packet(TASK_RESULT, task_id, self.worker_id, self.args.epoch,
                             attempt, answer)
        now = time.perf_counter()
        wait = self.ack_timeout.value
        with self.lock:
            self.pending[task_id] = {"packet": packet, "sent_at": now, "tries": 1,
                                     "wait": wait, "next_try": now + wait}
        self.send(packet)

    def compute_loop(self):
        while not self.stopping.is_set():
            try:
                item = self.tasks.get(timeout=0.5)  # timeout: Ctrl+C works on Windows
            except queue.Empty:
                continue
            if item is None or self.stopping.is_set():
                break
            task_id, attempt, payload = item
            wall_start, start = time.time(), time.perf_counter()
            try:
                answer = solve(payload)
            except ValueError:
                print(f"Task {task_id} has an invalid payload, ignored", flush=True)
                continue
            # Optional: make every task last a fixed time, to simulate a bigger job.
            rest = self.args.task_time_ms / 1000 - (time.perf_counter() - start)
            if rest > 0:
                time.sleep(rest)
            self.compute_time += time.perf_counter() - start
            self.executed += 1
            self.execution_log.writerow([task_id, attempt, f"{wall_start:.6f}",
                                         f"{time.time():.6f}", len(payload),
                                         answer.decode()])
            with self.lock:
                self.answers[task_id] = answer
            self.send_result(task_id, attempt, answer)

    # ------------------------------------------------------------ output
    def write_stats(self):
        """worker_idle_time_ms = (first task received ... STOP received) - computing."""
        active = 0.0
        if self.first_task_at is not None:
            active = (self.stopped_at or time.perf_counter()) - self.first_task_at
        idle = max(0.0, active - self.compute_time)
        row = {
            "worker_id": self.worker_id,
            "tasks_executed": self.executed,
            "active_time_ms": f"{active * 1000:.1f}",
            "compute_time_ms": f"{self.compute_time * 1000:.1f}",
            "worker_idle_time_ms": f"{idle * 1000:.1f}",
            **self.stats,
            "tasks_reassembled": self.reassembler.reassembled,
            "fragments_out_of_order": self.reassembler.out_of_order,
            "tasks_with_missing_fragments": self.reassembler.incomplete,
            "final_ack_timeout_ms": f"{self.ack_timeout.value * 1000:.1f}",
        }
        file_name = os.path.join(self.args.log_dir, f"worker{self.worker_id}_stats.csv")
        with open(file_name, "w", newline="") as f:
            writer = csv.DictWriter(f, row.keys())
            writer.writeheader()
            writer.writerow(row)
        print(f"Worker {self.worker_id}: {self.executed} tasks, "
              f"compute_time_ms = {self.compute_time * 1000:.0f}, "
              f"worker_idle_time_ms = {idle * 1000:.0f}, "
              f"retransmissions = {self.stats['results_retransmitted']}", flush=True)

    def run(self):
        self.join()
        network = threading.Thread(target=self.network_loop, daemon=True)
        network.start()
        try:
            self.compute_loop()
        finally:
            self.stopping.set()
            network.join(timeout=2)
            self.write_stats()
            self.execution_file.close()
            self.log.close()


def main():
    parser = argparse.ArgumentParser(description="RJDAP Worker Node (client)")
    parser.add_argument("--host", default="127.0.0.1", help="address of the server")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument("--bind-ip", default="", help="own address (default: automatic)")
    parser.add_argument("--bind-port", type=int, default=0,
                        help="own port (default: any free port)")
    parser.add_argument("--epoch", type=int, default=1,
                        help="session number, increase it when a worker restarts")
    parser.add_argument("--task-time-ms", type=float, default=0,
                        help="make every task last at least this long")
    parser.add_argument("--log-dir", default="logs/manual")
    args = parser.parse_args()

    node = WorkerNode(args)
    try:
        node.run()
    except KeyboardInterrupt:
        print("\nStopped by the user")
    finally:
        node.sock.close()


if __name__ == "__main__":
    main()
