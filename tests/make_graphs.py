"""Reads logs/<scenario>/measurements.csv, writes results/measurements.csv (every run)
and results/statistics.csv (min / median / max), and draws the graphs.

  pip install matplotlib
  python make_graphs.py

Only measured values are plotted. Bars and points show the median of the runs,
the black line shows the range from minimum to maximum.
"""

import csv
import os
import statistics

from common import COLUMNS, ROOT, read_csv

RESULTS = os.path.join(ROOT, "results")
SCENARIOS = [  # folder in logs/, label in the graphs
    ("baseline", "Baseline\n(no impairment)"),
    ("worker_crash", "Worker crash\n(worker 1 killed)"),
    ("severe_loss", "Severe loss\n(10% both ways)"),
    ("delayed_acks", "Delayed ACKs\n(150 ms server side)"),
]
LOSS_LEVELS = [(0, "baseline"), (5, "loss_sweep/loss_5"), (10, "severe_loss"),
               (20, "loss_sweep/loss_20")]
EXTRA = ["loss_sweep/loss_5", "loss_sweep/loss_20", "fragmentation"]
METRICS = ["total_completion_time", "reassigned_task_count",
           "duplicate_results_dropped", "worker_idle_time_ms"]


def load(scenario):
    return read_csv(os.path.join(ROOT, "logs", scenario, "measurements.csv"))


def values(scenario, metric):
    return [float(r[metric]) for r in load(scenario) if r[metric] != ""]


def write_tables():
    os.makedirs(os.path.join(RESULTS, "graphs"), exist_ok=True)
    everything = [name for name, _ in SCENARIOS] + EXTRA
    with open(os.path.join(RESULTS, "measurements.csv"), "w", newline="") as f:
        writer = csv.DictWriter(f, COLUMNS)
        writer.writeheader()
        for scenario in everything:
            writer.writerows(load(scenario))
    with open(os.path.join(RESULTS, "statistics.csv"), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["scenario", "metric", "runs", "min", "median", "max"])
        for scenario in everything:
            for metric in METRICS:
                v = values(scenario, metric)
                if v:
                    writer.writerow([scenario, metric, len(v), f"{min(v):g}",
                                     f"{statistics.median(v):g}", f"{max(v):g}"])


def draw():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    BLUE, INK, MUTED, GRID = "#257de0", "#191919", "#666666", "#e4e4e4"
    plt.rcParams.update({"font.size": 11, "text.color": INK, "axes.labelcolor": MUTED,
                         "xtick.color": MUTED, "ytick.color": MUTED,
                         "axes.edgecolor": GRID, "figure.facecolor": "white"})

    def finish(fig, ax, title, ylabel, name, runs):
        ax.set_title(title, loc="left", fontsize=13, fontweight="bold", pad=14)
        ax.set_ylabel(ylabel)
        ax.set_ylim(0, ax.get_ylim()[1] * 1.04)
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.tick_params(length=0)
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        fig.text(0.01, 0.01, f"Blue and number: median of {runs} runs; black line: min to max",
                 fontsize=9, color=MUTED)
        fig.tight_layout(rect=(0, 0.04, 1, 1))
        fig.savefig(os.path.join(RESULTS, "graphs", name), dpi=160)
        plt.close(fig)

    def number(value):
        return f"{value:.0f}" if value >= 100 or value == int(value) else f"{value:.1f}"

    def bars(metric, title, ylabel, name, scale=1.0):
        data = [(label, [v * scale for v in values(s, metric)]) for s, label in SCENARIOS]
        data = [(label, v) for label, v in data if v]
        if not data:
            return
        fig, ax = plt.subplots(figsize=(8, 4.6))
        for x, (_, v) in enumerate(data):
            median = statistics.median(v)
            ax.bar(x, median, width=0.5, color=BLUE)
            ax.plot([x, x], [min(v), max(v)], color=INK, linewidth=1.6)
            ax.annotate(number(median), (x, median), xytext=(6, 3), color=INK,
                        textcoords="offset points", fontweight="bold")
        ax.set_xticks(range(len(data)), [label for label, _ in data])
        finish(fig, ax, title, ylabel, name, runs_text(data))

    def loss_line(metric, title, ylabel, name):
        data = [(level, values(s, metric)) for level, s in LOSS_LEVELS]
        data = [(level, v) for level, v in data if v]
        if len(data) < 2:
            return
        fig, ax = plt.subplots(figsize=(8, 4.6))
        ax.plot([level for level, _ in data], [statistics.median(v) for _, v in data],
                color=BLUE, linewidth=2, marker="o", markersize=8, clip_on=False, zorder=3)
        for level, v in data:
            ax.plot([level, level], [min(v), max(v)], color=INK, linewidth=1.6)
            median = statistics.median(v)
            first = level == data[0][0]  # the first label goes above its point
            ax.annotate(number(median), (level, median), color=INK, fontweight="bold",
                        xytext=(-4, 9) if first else (8, -15), textcoords="offset points")
        ax.set_xticks([level for level, _ in data], [f"{level}%" for level, _ in data])
        ax.set_xlabel("NETEM packet loss in each direction")
        finish(fig, ax, title, ylabel, name, runs_text(data))

    def runs_text(data):
        counts = sorted({len(v) for _, v in data})
        return "/".join(map(str, counts))

    bars("total_completion_time", "Completion time vs. network condition",
         "total_completion_time (s)", "1_completion_time_vs_condition.png")
    bars("reassigned_task_count", "Reassigned tasks vs. test scenario",
         "reassigned_task_count (tasks)", "2_reassignment_vs_scenario.png")
    loss_line("duplicate_results_dropped", "Duplicate results dropped vs. packet loss",
              "duplicate_results_dropped", "3_duplicates_vs_packet_loss.png")
    bars("worker_idle_time_ms", "Worker idle time vs. test scenario",
         "worker_idle_time (s, average per worker)", "4_idle_time_vs_scenario.png", 0.001)
    loss_line("reassigned_task_count", "Reassigned tasks vs. packet loss",
              "reassigned_task_count (tasks)", "5_reassignment_vs_packet_loss.png")
    loss_line("total_completion_time", "Completion time vs. packet loss",
              "total_completion_time (s)", "6_completion_time_vs_packet_loss.png")


write_tables()
print("Tables written to results/measurements.csv and results/statistics.csv")
try:
    draw()
    print("Graphs written to results/graphs/")
except ImportError:
    print("matplotlib is missing, no graphs. Install it with: pip install matplotlib")
