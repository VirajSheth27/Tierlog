#!/usr/bin/env python3
"""Basic-vs-scaled charts for the AWS runs. Writes aws/results/charts/*.png.

Reads only files under aws/results/ (bench output, steps.csv, run logs, and the
CloudWatch CSVs in aws/results/charts/data/). Touches nothing outside aws/.
Run with the venv outside the repo:  ~/.cache/tierlog-aws/venv/bin/python aws/report/charts_aws.py
"""
import csv
import datetime as dt
import glob
import os
import re
import sys
from collections import defaultdict

sys.dont_write_bytecode = True
import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "results"))
OUT = os.path.join(ROOT, "charts")
DAY = "2026-12-14"

# Validated categorical slots (dataviz reference palette, light mode): basic = slot 1, scaled = slot 2.
BASIC, SCALED, THIRD = "#2a78d6", "#eb6834", "#1baf7a"
INK, INK2, GRID, MUTED, SURFACE = "#0b0b0b", "#52514e", "#e6e6e3", "#a3a29c", "#fcfcfb"
plt.rcParams.update({
    "figure.dpi": 150, "savefig.dpi": 150, "font.size": 9.5,
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titlecolor": INK,
    "axes.titlesize": 10.5, "axes.titleweight": "bold", "lines.linewidth": 2, "legend.frameon": False,
})


def run(env, test):
    ds = sorted(glob.glob(os.path.join(ROOT, env, test, "*/")))
    return ds[-1] if ds else None


def per_second(d, name):
    """Sum acked/sent/failed per unix second over both loadgens; worst p99."""
    agg = defaultdict(lambda: [0, 0, 0, 0.0])
    for f in glob.glob(os.path.join(d, name, "*", name, "timeseries.csv")):
        rows = list(csv.DictReader(open(f)))[:-1]  # last second is partial
        for r in rows:
            s = int(r["unix_ms"]) // 1000
            a = agg[s]
            a[0] += int(r["sent"]); a[1] += int(r["acked"]); a[2] += int(r["failed"])
            a[3] = max(a[3], float(r["p99_ms"] or 0))
    return dict(sorted(agg.items()))


def log_time(d, pattern):
    """Unix seconds of the first run.log line matching pattern ([HH:MM:SS] ...)."""
    for line in open(os.path.join(d, "run.log")):
        m = re.match(r"\[(\d\d:\d\d:\d\d)\] (.*)", line)
        if m and re.search(pattern, m.group(2)):
            t = dt.datetime.fromisoformat(f"{DAY}T{m.group(1)}+00:00")
            return int(t.timestamp())
    return None


def save(fig, name, note):
    fig.text(0.01, -0.03, note, fontsize=7.5, color=INK2, ha="left", va="top", wrap=True)
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    fig.savefig(p, bbox_inches="tight")
    plt.close(fig)
    print("wrote", os.path.relpath(p, os.path.dirname(ROOT)))


def cloudwatch(env):
    rows = defaultdict(lambda: defaultdict(dict))  # metric -> instance -> ts -> value
    for r in csv.DictReader(open(os.path.join(OUT, "data", f"cloudwatch-{env}.csv"))):
        ts = int(dt.datetime.fromisoformat(r["timestamp"]).timestamp())
        rows[r["metric"]][r["instance"]][ts] = float(r["value"])
    return rows


def window(d):
    a, b = open(os.path.join(d, "window.txt")).read().split()
    return int(a) // 1000, int(b) // 1000


# 1. Capacity: offered vs acked, and p99, from steps.csv -------------------------------
def capacity():
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4))
    for env, color, label in (("basic", BASIC, "Basic (1 node)"), ("scaled", SCALED, "Scaled (4 brokers)")):
        rows = list(csv.DictReader(open(os.path.join(run(env, "B1"), "steps.csv"))))
        x = [int(r["offered"]) / 1000 for r in rows]
        y = [float(r["acked_per_s"]) / 1000 for r in rows]
        p = [float(r["p99_ms"]) for r in rows]
        ax1.plot(x, y, color=color, marker="o", ms=6, label=label)
        ax2.plot(x, p, color=color, marker="o", ms=6, label=label)
    lim = 105
    ax1.plot([0, lim], [0, lim], color=MUTED, lw=1, ls="--", label="acked = offered")
    ax1.set(title="B1 vs S-B1: confirmed writes vs offered load", xlabel="Offered (thousand records/s, 1 KB)",
            ylabel="Confirmed (thousand records/s)", xlim=(0, 115), ylim=(0, 70))
    ax1.legend(loc="upper left")
    ax2.set_yscale("log")
    ax2.set(title="p99 write latency at each step", xlabel="Offered (thousand records/s, 1 KB)", ylabel="p99 (ms, log scale)", xlim=(0, 115))
    ax2.legend(loc="upper left")
    save(fig, "01_capacity_b1_vs_sb1.png",
         "Same 2 loadgens, topic 'bench' (12 partitions, RF 1, acks=all). Basic collapses above ~25k/s when its disk fills; scaled acks all 60k/s (its limit was not reached).")


# 2. CPU per machine during B1 / S-B1 (small multiples, same y-axis) --------------------
def cpu():
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, env, color, title in ((axes[0], "basic", BASIC, "Basic B1"), (axes[1], "scaled", SCALED, "Scaled S-B1")):
        t0, t1 = window(run(env, "B1"))
        cw = cloudwatch(env)["CPUUtilization"]
        for inst in sorted(cw):
            pts = sorted((t, v) for t, v in cw[inst].items() if t0 - 60 <= t <= t1 + 60)
            if not pts:
                continue
            xs = [(t - t0) / 60 for t, _ in pts]; ys = [v for _, v in pts]
            if inst.startswith("loadgen"):
                c, lw, z = MUTED, 1.5, 1
            elif inst.startswith("controller"):
                c, lw, z = THIRD, 1.5, 2
            else:
                c, lw, z = color, 2, 3
            lab = {"node-1": "node-1 (controller + broker)", "broker-1": "brokers 1–4", "controller-1": "controllers 1–3",
                   "loadgen-1": "loadgens 1–2"}.get(inst, "_nolegend_")
            ax.plot(xs, ys, color=c, lw=lw, zorder=z, label=lab)
        ax.axhline(80, color=INK2, lw=1, ls=":")
        ax.text(0.0, 82, "80% loadgen validity limit", color=INK2, fontsize=7.5)
        ax.set(title=f"{title}: CPU per machine", xlabel="Minutes into the test", ylim=(0, 100))
        ax.legend(loc="upper right")
    axes[0].set_ylabel("CPU (%, 1-min average)")
    save(fig, "02_cpu_per_machine_b1_vs_sb1.png",
         "CloudWatch CPUUtilization (1-min average). Basic's node peaked at 58.5% while throughput collapsed, so its wall was not CPU; scaled brokers peaked at 29.9–32.5%, controllers at 4.4–7.1%.")


# 3. Tiering: data in vs data uploaded to S3 (the B7 wall) ------------------------------
def tiering():
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, env, title, nodes in ((axes[0], "basic", "Basic (1 uploader): B1 + B2", ["node-1"]),
                                  (axes[1], "scaled", "Scaled (4 uploaders): S-B1 + S-B2", [f"broker-{i}" for i in range(1, 5)])):
        t0 = window(run(env, "B1"))[0]; t1 = window(run(env, "B2"))[1]
        cw = cloudwatch(env)
        for metric, color, lab in (("NetworkIn", BASIC, "data in (writes + replication)"), ("NetworkOut", SCALED, "data out (S3 uploads)")):
            tot = defaultdict(float)
            for n in nodes:
                for t, v in cw[metric][n].items():
                    if t0 - 60 <= t <= t1 - 60:  # whole-minute buckets: drop the minute S-B3 started in
                        tot[t] += v / 60 / 1e6
            pts = sorted(tot.items())
            xs = [(t - t0) / 60 for t, _ in pts]; ys = [v for _, v in pts]
            ax.plot(xs, ys, color=color, label=lab)
        ax.set(title=title, xlabel="Minutes from start of B1")
        ax.legend(loc="center right")
    axes[0].set_ylabel("MB/s (1-min average, summed over TierLog machines)")
    save(fig, "03_tiering_in_vs_upload.png",
         "CloudWatch NetworkIn/NetworkOut. Basic uploads ~13 MB/s while more arrives, so its 8 GB disk filled to 99% (B7). Each scaled broker also uploads ~13 MB/s, but there are 4 of them.")


# 4. Overload at 26k/s: loadgen-2's half (13k/s) for both envs -------------------------
def overload():
    fig, ax = plt.subplots(figsize=(11, 4))
    def half(env):
        f = glob.glob(os.path.join(run(env, "B2"), "overload", "loadgen-2", "overload.log"))[0]
        pts, prev = [], 0
        for line in open(f):
            m = re.match(r"\s+t=\s*(\d+)s acked=(\d+)", line)
            if m:
                t, a = int(m.group(1)), int(m.group(2)); pts.append((t, (a - prev) / 5 / 1000)); prev = a
        return pts
    for env, color, lab, lw, z in (("scaled", SCALED, "Scaled S-B2: full 180 s", 5, 1), ("basic", BASIC, "Basic B2: stopped at 170 s", 2, 2)):
        pts = half(env)
        ax.plot([t for t, _ in pts], [v for _, v in pts], color=color, lw=lw, zorder=z, label=f"{lab} (loadgen-2, 5 s steps)")
    ax.axvline(170, color=BASIC, lw=1, ls=":")
    ax.text(168, 6, "disk guard stopped basic:\nnode disk > 80% (B7)", color=INK, fontsize=8, ha="right")
    ax.axhline(13, color=MUTED, lw=1, ls="--"); ax.text(2, 13.3, "loadgen-2 offered 13k/s (half of 26k = 1.3 × basic C)", color=INK2, fontsize=8)
    ax.set(title="B2 vs S-B2: 26,000 records/s for 3 minutes (loadgen-2's half shown)", xlabel="Seconds into the test",
           ylabel="Confirmed (thousand records/s)", ylim=(0, 16), xlim=(0, 185))
    ax.legend(loc="lower right")
    save(fig, "04_overload_b2_vs_sb2.png",
         "loadgen-1's basic B2 log was lost (harness /tmp issue); CloudWatch shows it sending ~14 MB/s and node-1 receiving 28.6 MB/s (~26k rec/s total). "
         "Basic kept up until its disk filled from tiering lag; scaled ran the full 3 minutes, p99 18 ms.")


# 5. Machine loss: basic per-second outage ---------------------------------------------
def machine_loss():
    fig, ax = plt.subplots(figsize=(11, 4))
    d = run("basic", "B9")
    ev = dict(x.split("=") for x in open(os.path.join(d, "events.txt")).read().split())
    s = per_second(d, "loss"); k = sorted(s); t0 = k[0]
    ax.plot([x - t0 for x in k], [s[x][1] / 1000 for x in k], color=BASIC, label="Basic: confirmed writes")
    stop, start = int(ev["stop_req"]) // 1000 - t0, int(ev["start_req"]) // 1000 - t0
    ax.axvspan(stop, start, color=GRID, zorder=0)
    ax.text((stop + start) / 2, 11.2, "node-1 stopped (ec2 stop-instances)", color=INK, fontsize=8, ha="center")
    ax.text(start + 3, 3.2, "start-instances: first write after 20 s,\nsteady throughput only after 95 s", color=INK, fontsize=8)
    ax.set(title="B9 + B11: losing basic's only machine = total outage (233 s at zero)", xlabel="Seconds into the test",
           ylabel="Confirmed (thousand records/s)", ylim=(0, 12.5))
    ax.legend(loc="upper right")
    save(fig, "05_machine_loss_b9.png",
         "Scaled S-B9 (broker-4 stopped, RF 3): throughput never reached zero; every partition paused 5.7–7.5 s (per-second data from one loadgen's acked.csv; see scaled/FINDINGS.md).")


# 6. Controller loss: basic vs scaled ----------------------------------------------------
def controller_loss():
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, env, color, title in ((axes[0], "basic", BASIC, "Basic B10: only controller stopped"),
                                  (axes[1], "scaled", SCALED, "Scaled S-B10: Raft leader stopped")):
        d = run(env, "B10"); s = per_second(d, "ctl"); k = sorted(s); t0 = k[0]
        ax.plot([x - t0 for x in k], [s[x][1] / 1000 for x in k], color=color, label="confirmed writes")
        ax.plot([x - t0 for x in k], [s[x][2] / 1000 for x in k], color=INK2, lw=1.2, label="failed writes")
        a = log_time(d, "systemctl stop") - t0; b = log_time(d, "systemctl start") - t0
        ax.axvspan(a, b, color=GRID, zorder=0)
        ax.text((a + b) / 2, 12.3, f"controller down {b - a} s", color=INK, fontsize=8, ha="center")
        ax.set(title=title, xlabel="Seconds into the test", ylim=(0, 13.5))
        ax.legend(loc="lower left")
    axes[0].set_ylabel("Thousand records/s")
    save(fig, "06_controller_loss_b10_vs_sb10.png",
         "Basic: writes reach zero from the 7th second after the stop (session timeout 6 s); 48 of 55 s with zero writes, 30,351 failed. Scaled: a new Raft leader takes over; 0 of 60 s at zero, 0 failed.")


# 7. E3: failover under hard kills -------------------------------------------------------
def e3():
    d = run("scaled", "E3")
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4), gridspec_kw={"width_ratios": [2.2, 1]})
    s = per_second(d, "e3"); k = sorted(s); t0 = k[0]
    ax1.plot([x - t0 for x in k], [s[x][1] for x in k], color=SCALED, label="confirmed writes (RF 3, 3 brokers)")
    ymax = max(s[x][1] for x in k) * 1.08
    rejoin = {r["kill"]: int(r["rejoin_ms"]) for r in csv.DictReader(open(os.path.join(d, "kills.csv")))}
    for line in open(os.path.join(d, "run.log")):
        m = re.match(r"\[(\d\d:\d\d:\d\d)\] kill (\d+): leader (\d+) -> (\d+) in (\d+) ms", line)
        if m:
            t = int(dt.datetime.fromisoformat(f"{DAY}T{m.group(1)}+00:00").timestamp()) - t0 - rejoin[m.group(2)] / 1000
            ax1.axvline(t, color=INK2, lw=1, ls=":")
            ax1.text(t + 0.5, ymax * 0.93, f"kill {m.group(2)}", color=INK, fontsize=8)
    ax1.set(title="E3: hard-killing the partition-0 leader 3 times", xlabel="Seconds into the test", ylabel="Confirmed records/s (spikes = retried writes landing)", ylim=(0, ymax))
    ax1.legend(loc="lower right")
    rows = list(csv.DictReader(open(os.path.join(d, "kills.csv"))))
    xs = [f"kill {r['kill']}" for r in rows]; ys = [int(r["new_leader_ms"]) / 1000 for r in rows]
    ax2.bar(xs, ys, color=SCALED, width=0.55, edgecolor=SURFACE, linewidth=2)
    for x, y in zip(xs, ys):
        ax2.text(x, y + 0.15, f"{y:.1f} s", ha="center", color=INK, fontsize=8.5)
    ax2.axhline(6.46, color=INK2, lw=1, ls="--"); ax2.text(-0.4, 6.6, "team local median 6.46 s", color=INK2, fontsize=8)
    ax2.set(title="Time to a new leader", ylabel="Seconds", ylim=(0, 10))
    save(fig, "07_e3_failover.png", "209,998 writes confirmed, 0 failed. Killed broker rejoined the ISR in ~19–20 s.")


# 8. Network ceiling and outage summary --------------------------------------------------
def headline():
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 3.8))
    vals = [("B3 network\n(64 KB, MB/s)", 113.0, 201.7)]
    x = range(len(vals))
    ax1.bar([0], [113.0], width=0.35, color=BASIC, label="Basic", edgecolor=SURFACE, linewidth=2)
    ax1.bar([0.4], [201.7], width=0.35, color=SCALED, label="Scaled", edgecolor=SURFACE, linewidth=2)
    for xx, v in ((0, 113.0), (0.4, 201.7)):
        ax1.text(xx, v + 4, f"{v:.0f} MB/s", ha="center", color=INK, fontsize=8.5)
    ax1.set_xticks([0.2]); ax1.set_xticklabels(["B3 vs S-B3: 64 KB writes, 40 s"])
    ax1.set(title="Network: confirmed write bandwidth", ylabel="MB/s", ylim=(0, 240)); ax1.legend(loc="upper left")
    labels = ["Machine loss\n(B9 vs S-B9)", "Controller loss\n(B10 vs S-B10)"]
    b, s = [233, 48], [0, 0]
    pos = [0, 1]
    ax2.bar([p - 0.18 for p in pos], b, width=0.34, color=BASIC, label="Basic", edgecolor=SURFACE, linewidth=2)
    ax2.bar([p + 0.18 for p in pos], [0.0001, 0.0001], width=0.34, color=SCALED, label="Scaled", edgecolor=SURFACE, linewidth=2)
    for p, v in zip(pos, b):
        ax2.text(p - 0.18, v + 4, f"{v} s", ha="center", color=INK, fontsize=8.5)
        ax2.text(p + 0.18, 4, "0 s", ha="center", color=INK, fontsize=8.5)
    ax2.set_xticks(pos); ax2.set_xticklabels(labels)
    ax2.set(title="Seconds with zero confirmed writes", ylabel="Seconds", ylim=(0, 260)); ax2.legend(loc="upper right")
    save(fig, "08_network_and_outages.png",
         "B3 lasted 40 s, so it shows t3.micro burst network; scaled was likely loadgen-limited (~133 MB/s out per loadgen).")


if __name__ == "__main__":
    for f in (capacity, cpu, tiering, overload, machine_loss, controller_loss, e3, headline):
        try:
            f()
        except Exception as ex:  # one broken chart shouldn't block the rest
            print(f"warning: {f.__name__} failed: {ex!r}", file=sys.stderr)
