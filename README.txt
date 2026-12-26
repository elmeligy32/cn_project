RJDAP - Reliable Job Dispatch & Aggregation Protocol
CSE361 Computer Networks - Project 2 - Phase 2 - Team 18

Repository: https://github.com/elmeligy32/cn_project
Linux verification environment: Debian GNU/Linux 13 (trixie), kernel 6.18.64, Python 3.12.16
Run the full baseline from the repository root: ./run_experiment.sh

Phase 1 demo video: https://drive.google.com/drive/folders/19t_N8G8xwAEfdaf5ffk_VhvozzRu4fxG?usp=drive_link

One server (Command Hub) gives 1,000 small compute tasks to 4 workers over UDP.
The protocol survives lost packets, late ACKs and crashed workers, and it
registers every result exactly once.


1. WHAT YOU NEED
----------------
Python 3.9 or newer. Server, client and all tests use only the standard library.
Only the graphs need one extra package:   pip install matplotlib
The NETEM tests (packet loss, delay) need Linux or WSL2, see section 4.
Tested on: Ubuntu 24.04 (kernel 6.8) with Python 3.13. The Phase 2 code has not been
tested on Windows yet: run tests/test_features.py there first.


2. FOLDERS
----------
src/protocol.py               header, checks, fragments, timeout formula, packet log
src/server.py                 Command Hub
src/client.py                 Worker Node
tests/test_features.py        22 tests, one mechanism at a time
tests/run_baseline.py         TEST 1  Baseline
tests/run_crash_test.py       TEST 2  Worker 1 is killed during the run
tests/run_loss_test.sh        TEST 3  NETEM loss 10%          (Linux / WSL2)
tests/run_delay_test.sh       TEST 4  NETEM delay 150ms       (Linux / WSL2)
tests/run_loss_sweep.sh       extra   loss 5% and 20%         (Linux / WSL2)
tests/run_fragmentation_test.sh extra 2000-byte tasks         (Linux / WSL2)
tests/run_all_tests.py        runs everything that your system can run
tests/make_graphs.py          tables and graphs from the measured CSV files
tests/common.py, run_one.py   shared code of the experiment scripts
tests/netlab.sh               creates the virtual network for the NETEM tests
logs/<scenario>/run1..run5    raw CSV files of every run
pcaps/<scenario>/run1..5.pcap packet captures
pcaps/rjdap.lua               makes Wireshark show our header fields by name
results/                      measurements.csv, statistics.csv, graphs/
documentation/                Mini-RFC, Phase 2 report
phase1_backup/                our Phase 1 submission, unchanged (without the video)


3. RUN IT ON WINDOWS (or Linux)
-------------------------------
Open a terminal in the Team18_Phase2 folder. On Linux write python3, not python.

By hand, in 5 terminals:
  Terminal 1:        python src/server.py
  Terminals 2 to 5:  python src/client.py        (the same command in each one)
The server starts when 4 workers have joined. The CSV files are in logs/manual.
To see a crash: start the workers with  --task-time-ms 25  and press Ctrl+C in one
of them while the server is counting.

Automatic tests:
  python tests/test_features.py      about 45 seconds
  python tests/run_baseline.py       TEST 1, 5 runs, about 1 minute
  python tests/run_crash_test.py     TEST 2, 5 runs, about 1 minute
Every run prints PASS or FAIL. UDP port 9999 must be free.
These runs write to logs_local/. Our recorded measurements in logs/ do not change.


4. NETEM TESTS WITH WSL2
------------------------
Windows cannot run NETEM. WSL2 gives you a real Linux kernel on the same PC.

Step 1. PowerShell as administrator, then restart the PC:
  wsl --install
After the restart open "Ubuntu" from the Start menu and choose a user name.

Step 2. PowerShell. NETEM needs WSL kernel 6.6 or newer (5.15 does not have it):
  wsl --update
  wsl --shutdown
  wsl uname -r

Step 3. In the Ubuntu window:
  sudo apt update
  sudo apt install -y iproute2 tcpdump python3 python3-matplotlib
  cp -r "/mnt/c/Users/YOUR_NAME/Downloads/Team18_Phase2" ~/
  cd ~/Team18_Phase2/tests
  sudo bash netlab.sh check
It must print "NETEM works.". Work in ~/ and not in /mnt/c: /mnt/c is very slow and
changes the measured times.

Step 4. Run the tests (all of them record pcap files):
  sudo python3 run_baseline.py --lab      TEST 1
  sudo python3 run_crash_test.py --lab    TEST 2
  sudo bash run_loss_test.sh              TEST 3
  sudo bash run_delay_test.sh             TEST 4
A new series REPLACES the old files of this scenario in logs/ and pcaps/. This is
why you work in a copy. Or run everything with one command (about 15 minutes):
  sudo python3 run_all_tests.py
  python3 make_graphs.py

Step 5. Copy the new files back to Windows:
  cp -r ~/Team18_Phase2 "/mnt/c/Users/YOUR_NAME/Desktop/Team18_Phase2_WSL"

Problems:
  "Specified qdisc kind is unknown"   the kernel has no NETEM: repeat step 2
  "$'\r': command not found"          Windows line endings: sed -i 's/\r$//' *.sh
  "Address already in use"            an old server runs: sudo pkill -f server.py


5. NETEM COMMANDS
-----------------
The scripts build two network namespaces connected by one virtual cable. The server
(10.18.0.1) sends through veth-hub, the workers (10.18.0.11 to .14) send through
veth-wrk. So we can impair only one direction. The scripts run these commands:

  TEST 3   ip netns exec rjdap-hub     tc qdisc add dev veth-hub root netem loss 10%
           ip netns exec rjdap-workers tc qdisc add dev veth-wrk root netem loss 10%
  TEST 4   ip netns exec rjdap-hub     tc qdisc add dev veth-hub root netem delay 150ms
  remove   ip netns exec rjdap-hub     tc qdisc del dev veth-hub root
  show     ip netns exec rjdap-hub     tc -s qdisc show dev veth-hub

The output of "tc -s" (with the number of dropped packets) is saved after every run
in netem_stats.txt. Without namespaces the same test works on the loopback
interface, but then both directions are changed:
           sudo tc qdisc add dev lo root netem loss 10%
           sudo tc qdisc del dev lo root


6. OPEN A PCAP IN WIRESHARK
---------------------------
  1. Install Wireshark. Open Help > About Wireshark > Folders, double-click
     "Personal Lua Plugins" and copy pcaps/rjdap.lua into that folder.
  2. Restart Wireshark and open pcaps/severe_loss/run1.pcap.
  3. Type a display filter:
       rjdap.task == 25              the whole life of one task
       rjdap.type == 5               only ACK_RESULT
       rjdap.attempt > 1             tasks that were dispatched again
       rjdap.frag_count > 1          fragments (in pcaps/fragmentation)
tcpdump runs on the server side. A packet that NETEM dropped is NOT in the pcap. To
see that it was sent, compare with server.csv or workerN.csv of the same run.


7. THE CSV FILES OF ONE RUN
---------------------------
server.csv, workerN.csv   every packet sent (TX) and received (RX) with its time
events.csv                crashes, timeouts, reassignments, dropped duplicates
tasks.csv                 which workers got each task and how many attempts it took
results.csv               the registered result of every task (one row per task)
summary.csv               the numbers of the server
workerN_tasks.csv         every computation that worker N did
workerN_stats.csv         compute time, idle time, retransmissions of worker N
run_info.txt              date, system, exact commands, exit codes
measurements.csv          (one level up) one row per run, with PASS or FAIL

The four metrics:
total_completion_time      seconds from the first dispatch to the last registered result
reassigned_task_count      tasks that were dispatched to a second worker
duplicate_results_dropped  results that arrived again and were ignored (and re-ACKed)
worker_idle_time_ms        time from a worker's first task until STOP, minus its
                           compute time; average of the workers that finished


8. SETTINGS
-----------
server.py  --host --port --tasks --workers --window --payload-size
           --heartbeat-timeout --task-timeout --min-task-timeout --max-task-timeout
           --log-dir
client.py  --host --port --bind-ip --bind-port --epoch --task-time-ms --log-dir

Why 25 ms? In the experiments every task lasts 25 ms (--task-time-ms 25): the worker
does the real hash search and then waits until 25 ms are over. Server, workers and
tcpdump share one computer. With very short tasks we would measure the CPU and not
the network. In Phase 1 the whole test took only 0.06 s, too short to kill a worker.

Window: the server gives every worker up to 4 tasks at once (--window 1 = Phase 1).
Two computers: start the server with --host 0.0.0.0 and the workers with
--host <IP of the server>, and allow UDP port 9999 in the firewall.


9. CHANGES SINCE PHASE 1
------------------------
Same header (21 bytes) and same 5 message types. New:
- Heartbeats every 0.1 s, also during a computation; the hub answers them.
- ACTIVE / INACTIVE workers; tasks of a dead worker are reassigned.
- A task timeout that adapts to the measured response time.
- Duplicate suppression also when two workers return the same task.
- Retransmission timer per result with growing waits, at most 5 sends.
- Fragmentation and reassembly with a checksum for the whole task.
- Complete datagrams are at most 512 bytes (Phase 1 allowed 512 + 21).
- Reliable STOP, stricter packet checks, idle time saved to CSV.
