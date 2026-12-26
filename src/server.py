"""RJDAP Command Hub (server).

Waits for the workers to join, then keeps every worker busy with a few tasks
(the "window"). New in Phase 2:

  - Heartbeat monitoring: every worker is ACTIVE or INACTIVE.
  - Crash recovery: the unfinished tasks of an INACTIVE worker go to other workers.
  - Task timeout: a task whose result does not arrive in time is dispatched again.
  - Exactly-once: every Task_ID is registered once, every extra copy of a result
    is counted as a duplicate and only acknowledged again.
  - Large tasks are cut into fragments of at most 512 bytes per datagram.
  - Reliable shutdown: STOP is repeated until the workers are silent.

Everything runs in one loop: receive a packet, handle it, check the timers.
"""

import argparse
import csv
import os
import socket
import time
from collections import Counter, deque

from protocol import (ACK_RESULT, HEARTBEAT, HEARTBEAT_TIMEOUT, STOP_TASK_ID,
                      TASK_DISPATCH, TASK_RESULT, WORKER_JOIN, PacketLog,
                      TimeoutEstimator, check_packet, make_fragments, make_packet,
                      make_task_payload, receive)

# Task states (Mini-RFC section 2.4)
WAITING, ASSIGNED, COMPLETED = "WAITING", "ASSIGNED", "COMPLETED"
# Worker states
ACTIVE, INACTIVE = "ACTIVE", "INACTIVE"

TIMER_CHECK = 0.02    # look at the timers every 20 ms
STOP_QUIET = 1.0      # shutdown ends when no worker was heard for this long
STOP_MAX = 10.0       # ... and never takes longer than this


class Task:
    """Everything the server knows about one task."""

    def __init__(self, task_id):
        self.id = task_id
        self.state = WAITING
        self.worker_id = None    # current owner (ownership information)
        self.attempt = 0         # number of times the task was dispatched
        self.deadline = None     # when the current attempt times out
        self.history = {}        # Attempt_Num -> (Worker_ID, time it was sent)
        self.reassigned = False  # was it ever given to a second worker?
        self.result = None
        self.completed_by = None
        self.completed_at = None


class Worker:
    """Everything the server knows about one worker."""

    def __init__(self, worker_id, addr, epoch, now, timeouts):
        self.id = worker_id
        self.addr = addr
        self.epoch = epoch
        self.status = ACTIVE
        self.last_heartbeat = None  # time of the last HEARTBEAT
        self.last_seen = now        # time of the last valid packet of any type
        self.must_answer = False    # True after a task timeout, until we hear from it
        self.outstanding = set()    # Task_IDs it is working on right now
        self.timeout = TimeoutEstimator(*timeouts)

    def can_receive(self):
        return self.status == ACTIVE and not self.must_answer


class CommandHub:
    def __init__(self, args):
        self.args = args
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((args.host, args.port))
        self.sock.settimeout(TIMER_CHECK)
        self.log = PacketLog("server", args.log_dir)
        self.events_file = open(os.path.join(args.log_dir, "events.csv"), "w",
                                newline="", buffering=1)
        self.events = csv.writer(self.events_file)
        self.events.writerow(["time", "event", "worker_id", "task_id", "attempt",
                              "detail"])

        self.workers = {}  # address -> Worker
        self.tasks = {i: Task(i) for i in range(1, args.tasks + 1)}
        self.queue = deque(self.tasks)  # Task_IDs never sent to anyone, in order
        self.retry = deque()            # Task_IDs that must be dispatched again
        self.completed = 0
        self.counters = Counter()
        self.rejected = Counter()       # reason -> number of rejected packets
        self.start_time = None
        self.total_time = None

    # ------------------------------------------------------------ small helpers
    def event(self, name, worker_id="", task_id="", attempt="", detail=""):
        """Write one line to events.csv (the story of the run)."""
        self.events.writerow([f"{time.time():.6f}", name, worker_id, task_id,
                              attempt, detail])

    def send(self, worker, packet):
        try:
            self.sock.sendto(packet, worker.addr)
        except OSError as error:  # for example: network unreachable
            self.event("send_error", worker.id, detail=str(error))
            return
        self.log.log("TX", worker.addr, packet)

    def worker_by_id(self, worker_id):
        for worker in self.workers.values():
            if worker.id == worker_id:
                return worker

    # ------------------------------------------------------------ giving out tasks
    def pick_task(self, worker):
        """Choose the next task for this worker. Tasks that must be repeated come
        first, and they go to a DIFFERENT worker whenever one is available."""
        others = any(w.can_receive() for w in self.workers.values() if w is not worker)
        for task_id in self.retry:
            if self.tasks[task_id].worker_id != worker.id or not others:
                self.retry.remove(task_id)
                return self.tasks[task_id]
        if self.queue:
            return self.tasks[self.queue.popleft()]
        return None

    def fill(self, worker):
        """Give tasks to this worker until its window is full."""
        while worker.can_receive() and len(worker.outstanding) < self.args.window:
            task = self.pick_task(worker)
            if task is None:
                return
            self.dispatch(task, worker)

    def dispatch(self, task, worker):
        now = time.perf_counter()
        if task.worker_id is not None:  # not the first time
            self.counters["redispatches"] += 1
            if task.worker_id != worker.id:
                self.event("task_reassigned", worker.id, task.id, task.attempt + 1,
                           f"from worker {task.worker_id}")
                if not task.reassigned:
                    task.reassigned = True
                    self.counters["reassigned_tasks"] += 1
            else:
                self.event("task_resent_same_worker", worker.id, task.id,
                           task.attempt + 1)
        task.state = ASSIGNED
        task.worker_id = worker.id
        task.attempt = min(task.attempt + 1, 255)  # Attempt_Num is a 1-byte field
        task.history[task.attempt] = (worker.id, now)
        # Every new attempt of the same task waits twice as long as the one before.
        wait = min(worker.timeout.value * 2 ** (task.attempt - 1),
                   worker.timeout.maximum)
        task.deadline = now + wait
        worker.outstanding.add(task.id)
        payload = make_task_payload(task.id, self.args.payload_size)
        for packet in make_fragments(TASK_DISPATCH, task.id, worker.id, worker.epoch,
                                     task.attempt, payload):
            self.send(worker, packet)

    def take_back(self, task):
        """Remove the task from its worker and put it in the retry queue."""
        worker = self.worker_by_id(task.worker_id)
        worker.outstanding.discard(task.id)
        task.state = WAITING
        self.retry.append(task.id)

    # ------------------------------------------------------------ timers
    def check_timers(self):
        now = time.perf_counter()

        # 1) Workers that stopped sending heartbeats.
        for worker in self.workers.values():
            silence = now - worker.last_seen
            if worker.status == ACTIVE and silence > self.args.heartbeat_timeout:
                worker.status = INACTIVE
                self.counters["workers_lost"] += 1
                unfinished = sorted(worker.outstanding)
                last = ("never" if worker.last_heartbeat is None
                        else f"{now - worker.last_heartbeat:.3f} s ago")
                self.event("worker_inactive", worker.id, detail=(
                    f"silent for {silence:.3f} s, last heartbeat {last}; "
                    f"unfinished tasks: {unfinished}"))
                print(f"Worker {worker.id} is INACTIVE (silent for {silence:.2f} s), "
                      f"taking back tasks {unfinished}", flush=True)
                for task_id in unfinished:
                    self.take_back(self.tasks[task_id])

        # 2) Tasks whose result did not arrive in time.
        for worker in self.workers.values():
            for task_id in sorted(worker.outstanding):
                task = self.tasks[task_id]
                if now > task.deadline:
                    self.counters["task_timeouts"] += 1
                    self.event("task_timeout", worker.id, task.id, task.attempt)
                    self.take_back(task)
                    # Maybe the packet was lost, maybe the worker is dead. Do not
                    # give it new tasks until we hear from it again.
                    worker.must_answer = True

        # 3) Give out tasks that are waiting.
        for worker in self.workers.values():
            self.fill(worker)

    # ------------------------------------------------------------ handling packets
    def handle(self, data, addr):
        self.log.log("RX", addr, data)
        p, reason = check_packet(data)
        if p is None:
            self.rejected[reason] += 1
            return
        if p["type"] == WORKER_JOIN:
            self.handle_join(p, addr)
            return

        worker = self.workers.get(addr)
        if worker is None or p["epoch"] != worker.epoch or p["worker_id"] != worker.id:
            # Not registered, or an old packet from a previous session.
            self.rejected["unknown_worker_or_old_epoch"] += 1
            return

        # Any valid packet proves that the worker is alive.
        worker.last_seen = time.perf_counter()
        worker.must_answer = False
        if worker.status == INACTIVE:
            worker.status = ACTIVE
            self.event("worker_active_again", worker.id)
            print(f"Worker {worker.id} is ACTIVE again", flush=True)

        if p["type"] == HEARTBEAT:
            worker.last_heartbeat = worker.last_seen
            # Answer, so that the worker knows the hub is alive too.
            self.send(worker, make_packet(HEARTBEAT, worker_id=worker.id,
                                          epoch=worker.epoch))
        elif p["type"] == TASK_RESULT:
            self.handle_result(p, worker)
        else:
            self.rejected["unexpected_message_type"] += 1

    def handle_join(self, p, addr):
        worker = self.workers.get(addr)
        now = time.perf_counter()
        if worker is None:
            worker = Worker(len(self.workers) + 1, addr, p["epoch"], now,
                            (self.args.task_timeout, self.args.min_task_timeout,
                             self.args.max_task_timeout))
            self.workers[addr] = worker
            self.event("worker_joined", worker.id,
                       detail=f"{addr[0]}:{addr[1]} epoch {worker.epoch}")
            print(f"Worker {worker.id} joined from {addr[0]}:{addr[1]}", flush=True)
        elif p["epoch"] > worker.epoch:
            # Same address, higher Worker_Epoch: the worker program was restarted.
            # Its old session is dead, so its tasks can be given out again at once,
            # without waiting for the heartbeat timeout.
            unfinished = sorted(worker.outstanding)
            self.event("worker_restarted", worker.id, detail=(
                f"epoch {worker.epoch} -> {p['epoch']}; unfinished tasks: {unfinished}"))
            print(f"Worker {worker.id} restarted with epoch {p['epoch']}", flush=True)
            for task_id in unfinished:
                self.take_back(self.tasks[task_id])
            worker.epoch = p["epoch"]
            worker.status = ACTIVE
            worker.must_answer = False
        elif p["epoch"] < worker.epoch:
            self.rejected["unknown_worker_or_old_epoch"] += 1
            return
        worker.last_seen = now

        # The reply is a WORKER_JOIN that carries the assigned Worker_ID.
        self.send(worker, make_packet(WORKER_JOIN, worker_id=worker.id,
                                      epoch=worker.epoch))
        if self.start_time is None and len(self.workers) >= self.args.workers:
            print(f"All workers joined, dispatching {self.args.tasks} tasks", flush=True)
            self.start_time = time.perf_counter()
            self.event("dispatch_started")

    def handle_result(self, p, worker):
        task = self.tasks.get(p["task_id"])
        # Accept a result only if this attempt was really sent to this worker.
        # (An attempt that timed out is fine too: a late result is still correct.)
        sent_to, sent_at = (task.history.get(p["attempt"], (None, None))
                            if task else (None, None))
        if sent_to != worker.id:
            self.rejected["result_for_task_not_assigned"] += 1
            return
        try:
            result = int(p["payload"].decode())
        except ValueError:
            self.rejected["bad_result_payload"] += 1
            return

        ack = make_packet(ACK_RESULT, task.id, worker.id, worker.epoch, p["attempt"])

        if task.state == COMPLETED:
            # DUPLICATE SUPPRESSION: do NOT register it again, only re-ACK it.
            self.counters["duplicates"] += 1
            if task.completed_by == worker.id:
                kind = "retransmission"         # our ACK was lost or late
                self.counters["duplicates_retransmission"] += 1
            else:
                kind = "second_worker"          # the task had been reassigned
                self.counters["duplicates_second_worker"] += 1
            self.event("duplicate_dropped", worker.id, task.id, p["attempt"], kind)
            self.send(worker, ack)
            return

        # First copy of this result: register it exactly once.
        worker.timeout.add_sample(time.perf_counter() - sent_at)
        if task.state == ASSIGNED:
            self.worker_by_id(task.worker_id).outstanding.discard(task.id)
        else:  # WAITING in the retry queue: no need to dispatch it again
            self.retry.remove(task.id)
        task.state = COMPLETED
        task.result = result
        task.completed_by = worker.id
        task.completed_at = time.perf_counter()
        self.completed += 1
        self.send(worker, ack)
        self.fill(worker)
        if self.completed % 100 == 0:
            print(f"{self.completed}/{self.args.tasks} tasks completed", flush=True)

    # ------------------------------------------------------------ main loop
    def run(self):
        print(f"Command Hub listening on {self.args.host}:{self.args.port}, "
              f"waiting for {self.args.workers} workers...", flush=True)
        next_check = 0
        while self.completed < self.args.tasks:
            data, addr = receive(self.sock)
            if data is not None:
                self.handle(data, addr)
            now = time.perf_counter()
            if self.start_time is not None and now >= next_check:
                self.check_timers()
                next_check = now + TIMER_CHECK
        self.total_time = time.perf_counter() - self.start_time
        self.event("queue_finished", detail=f"{self.total_time:.3f} s")

    def shutdown(self):
        """Tell every worker that the queue is finished. A STOP can be lost, so
        every worker that is still talking to us gets another STOP."""
        def send_stop(worker):
            self.send(worker, make_packet(TASK_DISPATCH, STOP_TASK_ID, worker.id,
                                          worker.epoch))
        for worker in self.workers.values():
            send_stop(worker)
        started = last_packet = time.perf_counter()
        while (time.perf_counter() - last_packet < STOP_QUIET
               and time.perf_counter() - started < STOP_MAX):
            data, addr = receive(self.sock)
            if data is not None and addr in self.workers:
                self.handle(data, addr)  # late results are duplicates: count, re-ACK
                send_stop(self.workers[addr])
                last_packet = time.perf_counter()

    # ------------------------------------------------------------ output files
    def write_files(self):
        def path(name):
            return os.path.join(self.args.log_dir, name)

        with open(path("results.csv"), "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["task_id", "worker_id", "result"])
            for task in self.tasks.values():
                writer.writerow([task.id, task.completed_by, task.result])

        with open(path("tasks.csv"), "w", newline="") as f:  # the task distribution
            writer = csv.writer(f)
            writer.writerow(["task_id", "state", "attempts", "workers_tried",
                             "completed_by", "first_dispatch_ms", "completed_ms"])
            for task in self.tasks.values():
                tried = [worker_id for worker_id, _ in task.history.values()]
                writer.writerow([
                    task.id, task.state, task.attempt, " ".join(map(str, tried)),
                    task.completed_by,
                    f"{(task.history[1][1] - self.start_time) * 1000:.3f}",
                    f"{(task.completed_at - self.start_time) * 1000:.3f}"])

        c = self.counters
        summary = {
            "tasks_completed": self.completed,
            "total_completion_time": f"{self.total_time:.3f}",
            "reassigned_task_count": c["reassigned_tasks"],
            "duplicate_results_dropped": c["duplicates"],
            "duplicates_from_retransmission": c["duplicates_retransmission"],
            "duplicates_from_second_worker": c["duplicates_second_worker"],
            "task_timeouts": c["task_timeouts"],
            "redispatches": c["redispatches"],
            "workers_marked_inactive": c["workers_lost"],
            "rejected_packets": sum(self.rejected.values()),
        }
        with open(path("summary.csv"), "w", newline="") as f:
            writer = csv.DictWriter(f, summary.keys())
            writer.writeheader()
            writer.writerow(summary)

        print("---- summary ----")
        for name, value in summary.items():
            print(f"{name:<31}= {value}")
        if self.rejected:
            print("rejected packets by reason     =", dict(self.rejected))
        for worker in self.workers.values():
            count = sum(t.completed_by == worker.id for t in self.tasks.values())
            print(f"worker {worker.id}: {count} tasks registered, {worker.status}, "
                  f"last task timeout {worker.timeout.value * 1000:.0f} ms")

    def close(self):
        self.log.close()
        self.events_file.close()
        self.sock.close()


def main():
    parser = argparse.ArgumentParser(description="RJDAP Command Hub (server)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument("--tasks", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4,
                        help="number of workers to wait for before starting")
    parser.add_argument("--window", type=int, default=4,
                        help="tasks a worker may hold at the same time (1 = Phase 1)")
    parser.add_argument("--payload-size", type=int, default=0,
                        help="make every task payload this many bytes (fragmentation test)")
    parser.add_argument("--heartbeat-timeout", type=float, default=HEARTBEAT_TIMEOUT,
                        help="seconds of silence before a worker is INACTIVE")
    parser.add_argument("--task-timeout", type=float, default=1.0,
                        help="first task timeout, before anything was measured")
    parser.add_argument("--min-task-timeout", type=float, default=0.5)
    parser.add_argument("--max-task-timeout", type=float, default=3.0)
    parser.add_argument("--log-dir", default="logs/manual")
    args = parser.parse_args()
    if args.tasks < 1 or args.workers < 1 or args.window < 1:
        parser.error("--tasks, --workers and --window must be at least 1")

    os.makedirs(args.log_dir, exist_ok=True)
    hub = CommandHub(args)
    try:
        hub.run()
        hub.shutdown()
        hub.write_files()
    except KeyboardInterrupt:
        print(f"\nStopped by the user, {hub.completed}/{args.tasks} tasks completed")
    finally:
        hub.close()


if __name__ == "__main__":
    main()
