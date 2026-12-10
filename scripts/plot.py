#!/usr/bin/env python3
"""Graphs from experiments/*.csv (written by cmd/bench) plus docs/architecture.png.

    python3 scripts/plot.py            # needs matplotlib

Every figure reads the *_summary CSV (mean and standard deviation over the repeated
runs); a figure is skipped if its CSV does not exist yet.
"""
import csv
import math
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXP = os.path.join(ROOT, "experiments")
DOCS = os.path.join(ROOT, "docs")
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
# fixed categorical order: one colour per membership change, the same in every figure
PER_CONSUMER = 3500  # records/s one consumer handled in the 1-consumer runs (250 us of work per record)
COLORS = {"join": "#257de0", "leave": "#f47230", "crash": "#00b894", "pause": "#f2a600"}

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": MUTED,
    "xtick.color": MUTED, "ytick.color": MUTED, "text.color": INK,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "axes.axisbelow": True,
    "legend.frameon": False, "figure.dpi": 150,
})


def rows(name):
    path = os.path.join(EXP, name)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return list(csv.DictReader(f))


def num(s):
    try:
        return float(s)
    except (TypeError, ValueError):
        return math.nan


def save(fig, name, where=EXP):
    os.makedirs(where, exist_ok=True)
    fig.tight_layout()
    fig.savefig(os.path.join(where, name))
    plt.close(fig)
    print("wrote", os.path.join(os.path.relpath(where, ROOT), name))


def throughput():
    r = rows("throughput_summary.csv")
    if not r:
        return
    labels = [f"acks={x['acks']}\n{x['producers']} producer{'s' if x['producers'] != '1' else ''}\n"
              f"{'idempotent' if x['idempotent'] == 'true' else 'no ids'}" for x in r]
    mean = [num(x["records_s_mean"]) / 1000 for x in r]
    std = [num(x["records_s_std"]) / 1000 for x in r]
    color = [("#257de0" if x["idempotent"] == "true" else "#f47230") for x in r]
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.bar(range(len(r)), mean, yerr=std, color=color, width=0.62, capsize=3,
           error_kw={"ecolor": MUTED, "lw": 1})
    ax.set_xticks(range(len(r)), labels, fontsize=8)
    ax.set_ylim(0, max(m + e for m, e in zip(mean, std)) * 1.28)
    ax.set_ylabel("producer throughput (k records/s)")
    ax.set_title("Producer throughput, 6 partitions × 3 replicas (mean ± SD of 3 runs)", loc="left", fontsize=10)
    ax.legend(handles=[plt.Rectangle((0, 0), 1, 1, color="#257de0"), plt.Rectangle((0, 0), 1, 1, color="#f47230")],
              labels=["idempotent (producer ids)", "no producer ids"], loc="upper left", ncol=2)
    save(fig, "throughput.png")


def grouped(summary, value, std, ylabel, title, name, log=False, model=False):
    r = rows(summary)
    if not r:
        return
    counts = sorted({int(x["consumers_before"]) for x in r})
    kinds = [k for k in COLORS if any(x["failure"] == k for x in r)]
    fig, ax = plt.subplots(figsize=(8, 4))
    w = 0.8 / len(kinds)
    for i, k in enumerate(kinds):
        by = {int(x["consumers_before"]): x for x in r if x["failure"] == k}
        xs = [j + (i - (len(kinds) - 1) / 2) * w for j in range(len(counts))]
        ys = [num(by[c][value]) if c in by else math.nan for c in counts]
        es = [num(by[c][std]) if c in by and std else 0 for c in counts]
        ax.bar(xs, ys, w * 0.9, yerr=es if std else None, color=COLORS[k], label=k, capsize=2,
               error_kw={"ecolor": MUTED, "lw": 1})
    ax.set_xticks(range(len(counts)), [str(c) for c in counts])
    ax.set_xlabel("consumers in the group before the change")
    ax.set_ylabel(ylabel)
    if log:
        ax.set_yscale("log")
        ax.set_ylim(top=max(num(x[value]) for x in r) * 6)
    elif model:
        # capacity model: one consumer handles ~PER_CONSUMER records/s and a partition is
        # read by one consumer, so the group drains PER_CONSUMER * 6 / ceil(6 / n_after)
        for i, k in enumerate(kinds):
            if k == "pause":
                continue  # the paused member rejoins a second later: no single group size
            for j, c in enumerate(counts):
                n_after = c + 1 if k == "join" else c - 1
                cap = PER_CONSUMER * 6 / math.ceil(6 / min(n_after, 6))
                x = j + (i - (len(kinds) - 1) / 2) * w
                ax.plot([x - w * 0.45, x + w * 0.45], [cap, cap], color=INK, lw=1.6,
                        label="capacity model" if (i, j) == (0, 0) else None)
        ax.set_ylim(top=ax.get_ylim()[1] * 1.15)
    ax.set_title(title, loc="left", fontsize=10)
    ax.legend(ncol=len(kinds) + (1 if model else 0), loc="upper left")
    save(fig, name)


def failover():
    r = rows("failover_summary.csv")
    if not r:
        return
    kinds = [x["kind"] for x in r]
    fig, ax = plt.subplots(figsize=(8, 4))
    w = 0.36
    xs = range(len(r))
    ax.bar([x - w / 2 for x in xs], [num(x["detect_ms"]) for x in r], w * 0.9, color="#257de0",
           yerr=[num(x["detect_ms_std"]) for x in r], capsize=2, error_kw={"ecolor": MUTED, "lw": 1},
           label="failure detected, new owner in place")
    ax.bar([x + w / 2 for x in xs], [num(x["pause_ms"]) for x in r], w * 0.9, color="#f47230",
           yerr=[num(x["pause_ms_std"]) for x in r], capsize=2, error_kw={"ecolor": MUTED, "lw": 1},
           label="longest pause seen by producers")
    ax.set_xticks(list(xs), [k.replace(" ", "\n", 1) if len(k) > 14 else k for k in kinds], fontsize=8)
    ax.set_ylabel("ms")
    ax.set_title("Failover time (mean ± SD)", loc="left", fontsize=10)
    ax.legend(loc="upper right")
    save(fig, "failover.png")


def architecture():
    fig, ax = plt.subplots(figsize=(11, 6.2))
    ax.set_xlim(0, 110)
    ax.set_ylim(0, 62)
    ax.axis("off")

    def box(x, y, w, h, text, fc="#f4f6f9", ec="#9aa5b1", bold=False, size=9):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.3,rounding_size=1.2",
                                    fc=fc, ec=ec, lw=1.2))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=size,
                fontweight="bold" if bold else "normal", color=INK, linespacing=1.35)

    def arrow(a, b, text="", dy=1.4, ha="center", style="->"):
        ax.annotate("", xy=b, xytext=a, arrowprops=dict(arrowstyle=style, color=MUTED, lw=1.2))
        if text:
            ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + dy, text, ha=ha, fontsize=7.5, color=MUTED)

    # ownership service
    ax.add_patch(FancyBboxPatch((4, 44), 102, 16.5, boxstyle="round,pad=0.3,rounding_size=1.5",
                                fc="#eaf2fd", ec="#257de0", lw=1.4))
    ax.text(6, 58, "Ownership service: 3 × metad, one Raft log (CheckQuorum, group commit, persistent)",
            fontsize=9, fontweight="bold", color="#0e3d7e")
    box(7, 46, 30, 9, "partitions\nleader · epoch · ISR\nreplica incarnations", fc="#ffffff", ec="#257de0")
    box(40, 46, 30, 9, "groups\ngeneration · members\nassignment · committed offsets", fc="#ffffff", ec="#257de0")
    box(73, 46, 30, 9, "leader only\nbroker leases (1.2 s) → elect\nconsumer sessions → leave", fc="#ffffff", ec="#257de0")

    # brokers
    for i, x in enumerate((6, 40, 74)):
        box(x, 17, 30, 17, "", fc="#fdf3ec", ec="#f47230")
        ax.text(x + 15, 31.5, f"broker {i + 1}", ha="center", fontsize=9, fontweight="bold", color="#8a3b0c")
        ax.text(x + 15, 24, ["leader of p0, p3\nfollower of p1, p2", "leader of p1, p4\nfollower of p0, p5",
                             "leader of p2, p5\nfollower of p3, p4"][i], ha="center", va="center", fontsize=8)
        ax.text(x + 15, 19.3, "segments · sparse index · epoch checkpoint", ha="center", fontsize=6.8, color=MUTED)
        arrow((x + 15, 34.4), (x + 15, 43.4), "heartbeat · AlterISR" if i == 0 else "", dy=-0.6, ha="left")
    arrow((36.3, 25.5), (39.7, 25.5), "", style="<-")
    arrow((70.3, 25.5), (73.7, 25.5), "", style="<-")
    ax.text(55, 13.5, "brokers pull from each other: fetch(offset, epoch) · a follower truncates via OffsetForLeaderEpoch",
            ha="center", fontsize=7.5, color=MUTED)

    # clients
    box(6, 1, 30, 9, "producers\nkey → partition · idempotent (pid, seq)\nbackpressure retry hint", fc="#ecf9f5", ec="#00b894", size=8)
    box(74, 1, 30, 9, "consumers\njoin/heartbeat/commit(generation)\nfetch below HW · max-unacked", fc="#ecf9f5", ec="#00b894", size=8)
    arrow((21, 10.4), (21, 16.6), "  produce", ha="left", dy=-0.8)
    arrow((89, 16.6), (89, 10.4), "fetch ≤ HW", ha="left", dy=-0.8)
    ax.text(55, 5.5, "HW = lowest log end over the ISR · retention only below HW", ha="center", fontsize=8, color=MUTED)
    save(fig, "architecture.png", DOCS)


if __name__ == "__main__":
    throughput()
    grouped("summary.csv", "reassign_ms", "reassign_ms_std", "ms until partitions are reassigned",
            "Rebalance time by membership change (log scale; mean ± SD)", "rebalance_time.png", log=True)
    grouped("summary.csv", "resume_ms", "resume_ms_std", "ms until moved partitions make progress again",
            "Time until consumption resumes on every moved partition (log scale)", "resume_time.png", log=True)
    grouped("summary.csv", "drain_rate_rps", None, "backlog drain rate (records/s)",
            "Backlog drain rate after the change, by group size (bar = measured, line = capacity model)", "drain_rate.png", model=True)
    failover()
    architecture()
