"""Feature tests: every mandatory Phase 2 mechanism is tested alone, with real UDP
packets on localhost. A "fake" hub or a "fake" worker inside the test lets us lose,
delay, repeat or damage exactly the packet we want.

  python test_features.py        (Windows or Linux, about 45 seconds)
"""

import csv
import os
import random
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
import zlib

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
sys.path.insert(0, SRC)
from protocol import (ACK_RESULT, HEADER_FORMAT, HEADER_SIZE, HEARTBEAT,  # noqa: E402
                      MAX_DATAGRAM, PROTOCOL_ID, TASK_DISPATCH, TASK_RESULT,
                      WORKER_JOIN, Reassembler, TimeoutEstimator, check_packet,
                      make_fragments, make_packet, make_task_payload, parse_packet,
                      solve)


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


class Process:
    """Runs server.py or client.py and keeps its log files in a temporary folder."""

    def __init__(self, test, script, port, *options, log_dir=None):
        self.dir = log_dir or tempfile.mkdtemp(prefix="rjdap_")
        self.process = subprocess.Popen(
            [sys.executable, "-u", os.path.join(SRC, script), "--port", str(port),
             "--log-dir", self.dir, *map(str, options)], stdout=subprocess.DEVNULL)
        test.addCleanup(self.stop)

    def stop(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()

    def read(self, name):
        return rows(os.path.join(self.dir, name))


class FakePeer:
    """A UDP socket controlled by the test. It can play the hub or a worker."""

    def __init__(self, test, port=0):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", port))
        self.port = self.sock.getsockname()[1]
        self.peer = None
        test.addCleanup(self.sock.close)

    def send(self, *args, **kwargs):
        self.sock.sendto(make_packet(*args, **kwargs), self.peer)

    def wait(self, *types, seconds=5.0, task_id=None):
        """Wait for a packet of one of these types. Returns None if none came."""
        end = time.perf_counter() + seconds
        while time.perf_counter() < end:
            self.sock.settimeout(max(0.001, end - time.perf_counter()))
            try:
                data, addr = self.sock.recvfrom(2048)
            except (socket.timeout, ConnectionResetError):
                continue
            p = parse_packet(data)
            if p and p["type"] in types and task_id in (None, p["task_id"]):
                self.peer = self.peer or addr
                return p
        return None

    def join(self, port, epoch=1):
        """Fake worker: register at the real hub."""
        self.peer = ("127.0.0.1", port)
        for _ in range(50):
            self.send(WORKER_JOIN, epoch=epoch)
            reply = self.wait(WORKER_JOIN, seconds=0.2)
            if reply:
                return reply["worker_id"]
        raise RuntimeError("could not join")


# ======================================================================= packets
class ProtocolValidation(unittest.TestCase):
    """FEATURE F"""

    def test_header_is_the_same_as_in_the_rfc(self):
        packet = make_packet(TASK_DISPATCH, 5, 2, 1, 1, make_task_payload(5))
        self.assertEqual(HEADER_SIZE, 21)
        self.assertEqual(packet.hex(" ").upper(),
                         "52 4A 01 03 00 00 00 05 00 02 00 01 01 00 01 00 0C 61 25 "
                         "97 AD 35 30 30 30 2C 36 30 30 30 2C 30 30")

    def test_invalid_packets_are_rejected(self):
        def build(proto=PROTOCOL_ID, version=1, kind=TASK_DISPATCH, index=0, count=1,
                  length=3, crc=zlib.crc32(b"abc"), payload=b"abc"):
            return struct.pack(HEADER_FORMAT, proto, version, kind, 1, 1, 1, 1, index,
                               count, length, crc) + payload
        self.assertIsNotNone(parse_packet(build()))
        bad = {
            "bad_protocol_id": build(proto=0x1234),
            "bad_version": build(version=9),
            "bad_message_type": build(kind=77),
            "bad_length": build(length=99),
            "bad_checksum": build(payload=b"abX"),
            "too_short": b"hello",
            "bad_fragment_fields": build(index=5, count=2),
        }
        for reason, data in bad.items():
            self.assertEqual(check_packet(data), (None, reason))
        self.assertEqual(check_packet(build(count=0))[1], "bad_fragment_fields")
        self.assertEqual(check_packet(build(kind=TASK_RESULT, count=2))[1],
                         "bad_fragment_fields")

    def test_random_bytes_never_crash_the_parser(self):
        rng = random.Random(18)
        good = make_packet(TASK_RESULT, 7, 1, 1, 1, b"7001")
        for _ in range(20000):
            check_packet(rng.randbytes(rng.randrange(60)))
            damaged = bytearray(good)
            damaged[rng.randrange(len(good))] ^= 1 << rng.randrange(8)
            check_packet(bytes(damaged))

    def test_hub_survives_garbage_and_wrong_messages(self):
        port = free_port()
        hub = Process(self, "server.py", port, "--tasks", 1, "--workers", 1)
        worker = FakePeer(self)
        worker_id = worker.join(port)
        self.assertEqual(worker.wait(TASK_DISPATCH)["task_id"], 1)
        worker.sock.sendto(b"garbage", worker.peer)
        worker.sock.sendto(b"", worker.peer)
        worker.send(TASK_RESULT, 999, worker_id, 1, 1, b"5")        # no such task
        worker.send(TASK_RESULT, 1, worker_id, 1, 9, b"5")          # no such attempt
        worker.send(TASK_RESULT, 1, worker_id, 1, 1, b"\xff\xfe")   # not a number
        stranger = FakePeer(self)
        stranger.peer = worker.peer
        stranger.send(TASK_RESULT, 1, worker_id, 1, 1, b"5")        # never joined
        worker.send(TASK_RESULT, 1, worker_id, 1, 1, b"1039")       # the real result
        self.assertIsNotNone(worker.wait(ACK_RESULT))
        hub.process.wait(10)
        self.assertEqual(hub.read("results.csv")[0]["result"], "1039")
        self.assertEqual(hub.read("summary.csv")[0]["rejected_packets"], "6")


# ======================================================================= fragments
class Fragmentation(unittest.TestCase):
    """FEATURE E"""

    def test_cut_and_rebuild_in_random_order(self):
        rng = random.Random(1)
        for size in (0, 1, 490, 491, 492, 512, 2000, 10000, 100000):
            payload = rng.randbytes(size)
            packets = make_fragments(TASK_DISPATCH, 1, 1, 1, 1, payload)
            self.assertTrue(all(len(p) <= MAX_DATAGRAM for p in packets))
            self.assertEqual(len(packets) > 1, size > 491)
            rng.shuffle(packets)
            reassembler = Reassembler()
            answers = [reassembler.add(parse_packet(p)) for p in packets]
            self.assertEqual(answers[-1], payload)
            self.assertTrue(all(a is None for a in answers[:-1]))

    def test_missing_fragment_is_detected(self):
        reassembler = Reassembler(timeout=0.05)
        packets = make_fragments(TASK_DISPATCH, 8, 1, 1, 1, b"x" * 2000)
        for i, packet in enumerate(packets):
            if i not in (1, 3):
                self.assertIsNone(reassembler.add(parse_packet(packet)))
        time.sleep(0.06)
        self.assertEqual(reassembler.drop_incomplete(), [(8, [1, 3])])
        self.assertEqual(reassembler.buffers, {})

    def test_wrong_whole_task_checksum_is_detected(self):
        # Every fragment is valid alone, but the trailer does not fit the content.
        reassembler = Reassembler()
        a = make_packet(TASK_DISPATCH, 1, 1, 1, 1, b"A" * 491, 0, 2)
        b = make_packet(TASK_DISPATCH, 1, 1, 1, 1, b"B" * 100, 1, 2)
        self.assertIsNone(reassembler.add(parse_packet(a)))
        self.assertIsNone(reassembler.add(parse_packet(b)))
        self.assertEqual(reassembler.corrupted, 1)

    def test_attempts_are_not_mixed(self):
        reassembler = Reassembler()
        first = make_fragments(TASK_DISPATCH, 1, 1, 1, 1, b"x" * 900)
        second = make_fragments(TASK_DISPATCH, 1, 1, 1, 2, b"x" * 900)
        self.assertIsNone(reassembler.add(parse_packet(first[0])))
        self.assertIsNone(reassembler.add(parse_packet(second[1])))
        self.assertEqual(reassembler.add(parse_packet(second[0])), b"x" * 900)

    def test_real_worker_rebuilds_a_large_task(self):
        hub = FakePeer(self)
        Process(self, "client.py", hub.port)
        hub.wait(WORKER_JOIN)
        hub.send(WORKER_JOIN, worker_id=1, epoch=1)
        payload = make_task_payload(3, size=3000)
        packets = make_fragments(TASK_DISPATCH, 3, 1, 1, 1, payload)
        self.assertEqual(len(packets), 7)
        for packet in packets[:-1]:                    # the last fragment is "lost"
            hub.sock.sendto(packet, hub.peer)
        self.assertIsNone(hub.wait(TASK_RESULT, seconds=1.0))
        packets = make_fragments(TASK_DISPATCH, 3, 1, 1, 2, payload)
        for packet in reversed(packets):               # second attempt, last one first
            hub.sock.sendto(packet, hub.peer)
        result = hub.wait(TASK_RESULT)
        self.assertEqual((result["payload"], result["attempt"]), (solve(payload), 2))

    def test_hub_and_four_workers_with_large_tasks(self):
        port = free_port()
        hub = Process(self, "server.py", port, "--tasks", 200, "--payload-size", 2000)
        workers = [Process(self, "client.py", port, log_dir=hub.dir) for _ in range(4)]
        hub.process.wait(30)
        for worker in workers:
            self.assertEqual(worker.process.wait(10), 0)
        for row in hub.read("results.csv"):
            payload = make_task_payload(int(row["task_id"]), 2000)
            self.assertEqual(row["result"], solve(payload).decode())
        sent = [p for p in hub.read("server.csv")
                if p["type"] == "TASK_DISPATCH" and p["task_id"] != "0"]
        self.assertGreaterEqual(len(sent), 1000)       # 200 tasks x 5 fragments
        self.assertEqual({p["frag_count"] for p in sent}, {"5"})
        self.assertLessEqual(max(int(p["payload_len"]) for p in sent) + 21, 512)


# ======================================================================= the hub
class HubReliability(unittest.TestCase):
    """FEATURES A, B and C on the server side"""

    def test_lost_ack_does_not_count_the_result_twice(self):
        port = free_port()
        hub = Process(self, "server.py", port, "--tasks", 2, "--workers", 1,
                      "--window", 1)
        worker = FakePeer(self)
        worker_id = worker.join(port)
        worker.wait(TASK_DISPATCH, task_id=1)
        for _ in range(3):  # 1 original + 2 retransmissions ("the ACK was lost")
            worker.send(TASK_RESULT, 1, worker_id, 1, 1, b"1039")
            self.assertEqual(worker.wait(ACK_RESULT)["task_id"], 1)  # ACK every time
        worker.send(TASK_RESULT, 2, worker_id, 1, 1, b"2518")
        worker.wait(ACK_RESULT, task_id=2)
        hub.process.wait(10)
        summary = hub.read("summary.csv")[0]
        self.assertEqual(summary["tasks_completed"], "2")
        self.assertEqual(summary["duplicate_results_dropped"], "2")
        self.assertEqual([r["task_id"] for r in hub.read("results.csv")], ["1", "2"])

    def test_silent_worker_loses_its_tasks_and_late_result_is_a_duplicate(self):
        port = free_port()
        hub = Process(self, "server.py", port, "--tasks", 4, "--workers", 2,
                      "--window", 2)
        silent, good = FakePeer(self), FakePeer(self)
        silent_id, good_id = silent.join(port), good.join(port)
        silent.wait(TASK_DISPATCH, task_id=1)       # gets tasks 1 and 2, then "dies"
        seen = {}
        end = time.perf_counter() + 5
        while len(seen) < 4 and time.perf_counter() < end:
            p = good.wait(TASK_DISPATCH, seconds=0.05)
            good.send(HEARTBEAT, worker_id=good_id, epoch=1)
            if p:
                seen[p["task_id"]] = p["attempt"]
                if p["task_id"] != 4:  # keep task 4 open, so the hub keeps running
                    good.send(TASK_RESULT, p["task_id"], good_id, 1, p["attempt"], b"1")
        self.assertEqual(seen, {3: 1, 4: 1, 1: 2, 2: 2})  # 1 and 2 have Attempt_Num 2
        silent.send(TASK_RESULT, 1, silent_id, 1, 1, b"1")   # late result
        self.assertEqual(silent.wait(ACK_RESULT)["task_id"], 1)
        good.send(TASK_RESULT, 4, good_id, 1, seen[4], b"1")
        hub.process.wait(10)
        summary = hub.read("summary.csv")[0]
        self.assertEqual(summary["reassigned_task_count"], "2")
        self.assertEqual(summary["workers_marked_inactive"], "1")
        self.assertEqual(summary["duplicates_from_second_worker"], "1")
        events = [(e["event"], e["worker_id"]) for e in hub.read("events.csv")]
        self.assertIn(("worker_inactive", str(silent_id)), events)
        self.assertIn(("worker_active_again", str(silent_id)), events)

    def test_restart_with_higher_epoch(self):
        port = free_port()
        hub = Process(self, "server.py", port, "--tasks", 1, "--workers", 1,
                      "--task-timeout", 3, "--heartbeat-timeout", 3)
        worker = FakePeer(self)
        worker_id = worker.join(port, epoch=1)
        self.assertEqual(worker.wait(TASK_DISPATCH)["attempt"], 1)
        started = time.perf_counter()
        self.assertEqual(worker.join(port, epoch=2), worker_id)  # same address and ID
        again = worker.wait(TASK_DISPATCH)
        self.assertEqual((again["epoch"], again["attempt"]), (2, 2))
        self.assertLess(time.perf_counter() - started, 1.0)      # no 3 s timeout needed
        worker.send(TASK_RESULT, 1, worker_id, 1, 1, b"7")       # old session: ignored
        self.assertIsNone(worker.wait(ACK_RESULT, seconds=0.3))
        worker.send(TASK_RESULT, 1, worker_id, 2, 2, b"1039")
        self.assertIsNotNone(worker.wait(ACK_RESULT))
        hub.process.wait(10)
        self.assertEqual(hub.read("results.csv")[0]["result"], "1039")

    def test_stop_is_repeated_until_the_worker_is_silent(self):
        port = free_port()
        Process(self, "server.py", port, "--tasks", 1, "--workers", 1)
        worker = FakePeer(self)
        worker_id = worker.join(port)
        worker.wait(TASK_DISPATCH)
        worker.send(TASK_RESULT, 1, worker_id, 1, 1, b"1039")
        self.assertIsNotNone(worker.wait(TASK_DISPATCH, task_id=0))  # this one is "lost"
        worker.send(HEARTBEAT, worker_id=worker_id, epoch=1)
        self.assertIsNotNone(worker.wait(TASK_DISPATCH, task_id=0))  # STOP again


# ======================================================================= the worker
class WorkerReliability(unittest.TestCase):
    """FEATURES A and D on the worker side"""

    def start_worker(self, *options):
        hub = FakePeer(self)
        worker = Process(self, "client.py", hub.port, *options)
        hub.wait(WORKER_JOIN)
        hub.send(WORKER_JOIN, worker_id=1, epoch=1)
        return hub, worker

    def test_join_is_repeated(self):
        hub = FakePeer(self)
        Process(self, "client.py", hub.port)
        self.assertIsNotNone(hub.wait(WORKER_JOIN))
        self.assertIsNotNone(hub.wait(WORKER_JOIN, seconds=2))  # no reply: sent again

    def test_heartbeats_continue_during_a_long_computation(self):
        hub, _ = self.start_worker("--task-time-ms", 1500)
        hub.send(TASK_DISPATCH, 1, 1, 1, 1, make_task_payload(1))
        heartbeats = 0
        while hub.wait(HEARTBEAT, TASK_RESULT)["type"] == HEARTBEAT:
            heartbeats += 1
        self.assertGreaterEqual(heartbeats, 10)  # about 15 in 1.5 seconds

    def test_long_tasks_do_not_make_workers_inactive(self):
        port = free_port()
        hub = Process(self, "server.py", port, "--tasks", 8, "--workers", 4,
                      "--window", 1, "--task-timeout", 5, "--min-task-timeout", 5,
                      "--max-task-timeout", 5)
        for _ in range(4):
            Process(self, "client.py", port, "--task-time-ms", 1200, log_dir=hub.dir)
        hub.process.wait(20)
        summary = hub.read("summary.csv")[0]
        self.assertEqual((summary["tasks_completed"], summary["workers_marked_inactive"],
                          summary["reassigned_task_count"]), ("8", "0", "0"))

    def test_retransmission_stops_after_five_tries(self):
        hub, worker = self.start_worker()
        hub.send(TASK_DISPATCH, 1, 1, 1, 1, make_task_payload(1))
        times = []
        end = time.perf_counter() + 12
        while time.perf_counter() < end:  # we never send an ACK, only heartbeats
            p = hub.wait(TASK_RESULT, HEARTBEAT)
            hub.send(HEARTBEAT, worker_id=1, epoch=1)
            if p["type"] == TASK_RESULT:
                times.append(time.perf_counter())
        gaps = [round(b - a, 1) for a, b in zip(times, times[1:])]
        self.assertEqual(len(times), 5)
        for gap, expected in zip(gaps, [1.0, 2.0, 2.0, 2.0]):  # waits longer each time
            self.assertAlmostEqual(gap, expected, delta=0.3)
        hub.send(TASK_DISPATCH, 0, 1, 1)  # STOP
        self.assertEqual(worker.process.wait(5), 0)
        self.assertEqual(worker.read("worker1_stats.csv")[0]["results_given_up"], "1")

    def test_late_ack_stops_the_retransmission(self):
        hub, _ = self.start_worker()
        hub.send(TASK_DISPATCH, 1, 1, 1, 1, make_task_payload(1))
        self.assertIsNotNone(hub.wait(TASK_RESULT))
        self.assertIsNotNone(hub.wait(TASK_RESULT, seconds=2))  # first retransmission
        hub.send(ACK_RESULT, 1, 1, 1, 1)
        self.assertIsNone(hub.wait(TASK_RESULT, seconds=3))     # silence after the ACK

    def test_repeated_dispatch_is_not_computed_twice(self):
        hub, worker = self.start_worker()
        for attempt in (1, 2):
            hub.send(TASK_DISPATCH, 1, 1, 1, attempt, make_task_payload(1))
            result = hub.wait(TASK_RESULT)
            self.assertEqual((result["attempt"], result["payload"]), (attempt, b"1039"))
            hub.send(ACK_RESULT, 1, 1, 1, attempt)
        hub.send(TASK_DISPATCH, 0, 1, 1)
        worker.process.wait(5)
        self.assertEqual(len(worker.read("worker1_tasks.csv")), 1)

    def test_worker_stops_when_the_hub_disappears(self):
        _, worker = self.start_worker()
        self.assertEqual(worker.process.wait(14), 0)  # HUB_TIMEOUT is 10 s

    def test_timeout_grows_on_a_slow_network(self):
        estimator = TimeoutEstimator(1.0, 0.2, 2.0)
        self.assertEqual(estimator.value, 1.0)
        for _ in range(50):
            estimator.add_sample(0.001)
        self.assertEqual(estimator.value, 0.2)  # never below the minimum
        for _ in range(50):
            estimator.add_sample(0.3)
        self.assertGreater(estimator.value, 0.3)
        self.assertLess(estimator.value, 0.5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
