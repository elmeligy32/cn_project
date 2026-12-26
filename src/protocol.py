"""RJDAP protocol: header format, message types, building and checking packets,
fragmentation, timeout calculation, packet logging, and the small hash-search
task that the workers compute. Both server.py and client.py import this file, so
the two sides always agree on the packet format.

Header (21 bytes, big-endian), exactly as in the Mini-RFC section 3.1:

  Offset Size Field
  0      2    Protocol_ID       (0x524A = "RJ")
  2      1    Version           (1)
  3      1    Message_Type      (1..5)
  4      4    Task_ID
  8      2    Worker_ID
  10     2    Worker_Epoch
  12     1    Attempt_Num
  13     1    Fragment_Index
  14     1    Fragment_Count
  15     2    Payload_Length
  17     4    Payload_Checksum  (CRC-32 of the payload of THIS packet)

The header did not change in Phase 2.
"""

import csv
import hashlib
import os
import random
import socket
import string
import struct
import threading
import time
import zlib

PROTOCOL_ID = 0x524A
VERSION = 1
HEADER_FORMAT = "!HBBIHHBBBHI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 21 bytes
MAX_PAYLOAD = 512                             # limit from the Mini-RFC, section 3

# The project says "maximum UDP application payload <= 512 bytes". From the point
# of view of UDP, our header is ALSO payload. To be safe we keep the whole
# datagram (header + data) at 512 bytes or less, so one packet carries at most
# 512 - 21 = 491 bytes of task data.
MAX_DATAGRAM = 512
MAX_FRAGMENT_DATA = MAX_DATAGRAM - HEADER_SIZE  # 491 bytes

# Message types (Mini-RFC section 3.2)
WORKER_JOIN = 1
HEARTBEAT = 2
TASK_DISPATCH = 3
TASK_RESULT = 4
ACK_RESULT = 5

TYPE_NAMES = {
    WORKER_JOIN: "WORKER_JOIN",
    HEARTBEAT: "HEARTBEAT",
    TASK_DISPATCH: "TASK_DISPATCH",
    TASK_RESULT: "TASK_RESULT",
    ACK_RESULT: "ACK_RESULT",
}

# A TASK_DISPATCH with Task_ID 0 and no payload means "queue finished, stop".
# Real tasks are numbered from 1.
STOP_TASK_ID = 0

# Heartbeats: a worker sends one every 0.1 s. The server calls a worker INACTIVE
# after 0.4 s of silence, so about 4 heartbeats in a row must be missing. This is
# shorter than the smallest task timeout (0.5 s), so a dead worker is found first
# and all its tasks are taken back together.
HEARTBEAT_INTERVAL = 0.1
HEARTBEAT_TIMEOUT = 0.4


# ---------------------------------------------------------------- building packets
def make_packet(msg_type, task_id=0, worker_id=0, epoch=0, attempt=0, payload=b"",
                frag_index=0, frag_count=1):
    """Build one RJDAP packet (header + payload) as bytes."""
    if len(payload) > MAX_FRAGMENT_DATA:
        raise ValueError("payload does not fit in one packet, use make_fragments()")
    header = struct.pack(
        HEADER_FORMAT,
        PROTOCOL_ID,
        VERSION,
        msg_type,
        task_id,
        worker_id,
        epoch,
        attempt,
        frag_index,
        frag_count,
        len(payload),
        zlib.crc32(payload),
    )
    return header + payload


def make_fragments(msg_type, task_id, worker_id, epoch, attempt, payload):
    """Build the list of packets that carry this payload.

    Small payload: one normal packet (Fragment_Index 0, Fragment_Count 1).
    Large payload: we add a 4-byte CRC-32 of the WHOLE payload at the end (the
    "task trailer") and cut everything into pieces of at most 491 bytes.
    """
    if len(payload) <= MAX_FRAGMENT_DATA:
        return [make_packet(msg_type, task_id, worker_id, epoch, attempt, payload)]
    data = payload + struct.pack("!I", zlib.crc32(payload))
    pieces = [data[i:i + MAX_FRAGMENT_DATA]
              for i in range(0, len(data), MAX_FRAGMENT_DATA)]
    if len(pieces) > 255:  # Fragment_Count is a 1-byte field
        raise ValueError("payload needs more than 255 fragments")
    return [make_packet(msg_type, task_id, worker_id, epoch, attempt, piece,
                        index, len(pieces))
            for index, piece in enumerate(pieces)]


# ---------------------------------------------------------------- checking packets
def check_packet(data):
    """Check received bytes. Returns (packet dict, None) if the packet is valid,
    or (None, reason) if it must be rejected. It never raises an exception."""
    if len(data) < HEADER_SIZE:
        return None, "too_short"
    (proto, version, msg_type, task_id, worker_id, epoch, attempt,
     frag_index, frag_count, length, checksum) = struct.unpack(
        HEADER_FORMAT, data[:HEADER_SIZE])
    payload = data[HEADER_SIZE:]
    if proto != PROTOCOL_ID:
        return None, "bad_protocol_id"
    if version != VERSION:
        return None, "bad_version"
    if msg_type not in TYPE_NAMES:
        return None, "bad_message_type"
    if length != len(payload) or length > MAX_PAYLOAD:
        return None, "bad_length"
    if zlib.crc32(payload) != checksum:
        return None, "bad_checksum"
    if frag_count == 0 or frag_index >= frag_count:
        return None, "bad_fragment_fields"
    if frag_count > 1 and msg_type != TASK_DISPATCH:
        return None, "bad_fragment_fields"  # only tasks are ever fragmented
    return {
        "type": msg_type,
        "task_id": task_id,
        "worker_id": worker_id,
        "epoch": epoch,
        "attempt": attempt,
        "frag_index": frag_index,
        "frag_count": frag_count,
        "payload": payload,
    }, None


def parse_packet(data):
    """Same as check_packet, but returns only the packet (None if not valid)."""
    return check_packet(data)[0]


def receive(sock):
    """Wait for one UDP packet. Returns (bytes, address), or (None, None) if
    nothing arrived before the socket timeout."""
    try:
        return sock.recvfrom(2048)
    except socket.timeout:
        return None, None
    except ConnectionResetError:
        # Windows only: raised after we sent something to a port that is closed
        # (for example to a crashed worker). It is not a problem for us.
        return None, None


# ---------------------------------------------------------------- reassembly
class Reassembler:
    """Puts the fragments of large tasks back together (used by the worker).

    Fragments can arrive in any order. They are stored by Fragment_Index and the
    task is returned only when all of them are here and the CRC-32 of the whole
    task is correct. Fragments of different attempts are never mixed.
    """

    def __init__(self, timeout=3.0):
        self.timeout = timeout  # seconds before an incomplete task is forgotten
        self.buffers = {}       # (Task_ID, Attempt_Num) -> {"count", "parts", "started"}
        self.reassembled = 0    # tasks that were rebuilt from 2 or more fragments
        self.out_of_order = 0   # fragments that arrived before an earlier fragment
        self.incomplete = 0     # tasks forgotten because fragments were missing
        self.corrupted = 0      # tasks whose whole-task CRC was wrong

    def add(self, p):
        """Add one TASK_DISPATCH packet. Returns the full payload or None."""
        if p["frag_count"] == 1:
            return p["payload"]
        key = (p["task_id"], p["attempt"])
        buffer = self.buffers.setdefault(
            key, {"count": p["frag_count"], "parts": {}, "started": time.perf_counter()})
        if buffer["count"] != p["frag_count"]:
            return None  # does not match the other fragments of this task
        if p["frag_index"] not in buffer["parts"] and p["frag_index"] != len(buffer["parts"]):
            self.out_of_order += 1
        buffer["parts"][p["frag_index"]] = p["payload"]
        if len(buffer["parts"]) < buffer["count"]:
            return None  # still waiting for more fragments

        del self.buffers[key]
        data = b"".join(buffer["parts"][i] for i in range(buffer["count"]))
        payload, trailer = data[:-4], data[-4:]
        if struct.pack("!I", zlib.crc32(payload)) != trailer:
            self.corrupted += 1
            return None
        self.reassembled += 1
        return payload

    def drop_incomplete(self):
        """Forget tasks that waited too long. Returns [(Task_ID, missing indexes)]."""
        now = time.perf_counter()
        dropped = []
        for key in list(self.buffers):
            buffer = self.buffers[key]
            if now - buffer["started"] > self.timeout:
                missing = [i for i in range(buffer["count"]) if i not in buffer["parts"]]
                dropped.append((key[0], missing))
                del self.buffers[key]
                self.incomplete += 1
        return dropped


# ---------------------------------------------------------------- timeouts
class TimeoutEstimator:
    """Calculates a timeout from measured response times (same idea as TCP):

        timeout = average + 4 * variation      (then kept between min and max)

    So the timeout grows by itself on a slow network and shrinks on a fast one.
    """

    def __init__(self, initial, minimum, maximum):
        self.minimum = minimum
        self.maximum = maximum
        self.average = None    # SRTT  in the Mini-RFC
        self.variation = None  # RTTVAR in the Mini-RFC
        self.value = initial   # used until the first measurement arrives

    def add_sample(self, seconds):
        if self.average is None:
            self.average = seconds
            self.variation = seconds / 2
        else:
            self.variation = 0.75 * self.variation + 0.25 * abs(self.average - seconds)
            self.average = 0.875 * self.average + 0.125 * seconds
        timeout = self.average + 4 * self.variation
        self.value = min(self.maximum, max(self.minimum, timeout))


# ---------------------------------------------------------------- the task
# Each task asks: "find the first number in [start, end) for which the SHA-256
# hex digest of SALT + number starts with PREFIX". The result is that number, or
# -1 if there is none. Normal tasks have no SALT (same task as in Phase 1).
# The SALT is only used to make large tasks for the fragmentation test. Because
# every byte of it goes into the hash, one wrong byte would change the result.
TASK_RANGE = 1000
PREFIX = "00"


def make_task_payload(task_id, size=0):
    """Build the text of a task. If size is given, add a salt so that the payload
    is exactly that many bytes. The salt depends only on the Task_ID (fixed seed),
    so every run produces the same tasks."""
    start = task_id * TASK_RANGE
    text = f"{start},{start + TASK_RANGE},{PREFIX}"
    if size > len(text) + 1:
        rng = random.Random(task_id)
        text += "," + "".join(rng.choices(string.ascii_letters + string.digits,
                                          k=size - len(text) - 1))
    return text.encode()


def solve(payload):
    """Compute one task. Raises ValueError if the payload is not a valid task."""
    fields = payload.decode().split(",")
    if len(fields) not in (3, 4):
        raise ValueError("not a task")
    start, end, prefix = fields[:3]
    salted = hashlib.sha256(fields[3].encode() if len(fields) == 4 else b"")
    for n in range(int(start), int(end)):
        digest = salted.copy()  # the salt is hashed only once, then we add the number
        digest.update(str(n).encode())
        if digest.hexdigest().startswith(prefix):
            return str(n).encode()
    return b"-1"


# ---------------------------------------------------------------- logging
class PacketLog:
    """Writes one CSV row for every packet sent (TX) or received (RX)."""

    def __init__(self, name, log_dir="logs"):
        os.makedirs(log_dir, exist_ok=True)
        # buffering=1 writes every line at once, so the log of a worker that is
        # killed in the crash test is still complete.
        self.file = open(os.path.join(log_dir, name + ".csv"), "w", newline="",
                         buffering=1)
        self.writer = csv.writer(self.file)
        self.lock = threading.Lock()  # the worker logs from two threads
        self.writer.writerow(["time", "direction", "peer", "type", "task_id",
                              "worker_id", "epoch", "attempt", "payload_len",
                              "frag_index", "frag_count"])

    def log(self, direction, peer, packet_bytes, when=None):
        now = f"{when or time.time():.6f}"
        peer = f"{peer[0]}:{peer[1]}"
        p, reason = check_packet(packet_bytes)
        if p is None:
            row = [now, direction, peer, "INVALID:" + reason,
                   "", "", "", "", len(packet_bytes), "", ""]
        else:
            row = [now, direction, peer, TYPE_NAMES[p["type"]], p["task_id"],
                   p["worker_id"], p["epoch"], p["attempt"], len(p["payload"]),
                   p["frag_index"], p["frag_count"]]
        with self.lock:
            if not self.file.closed:
                self.writer.writerow(row)

    def close(self):
        with self.lock:
            self.file.close()
