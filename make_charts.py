#!/usr/bin/env python3
"""Turn output/corridor_stats.csv (written by bus_analytics.py) into PNG charts.

Needs only pandas and matplotlib; no Spark or Kafka. Run it in the WSL2 venv:
    python make_charts.py
Charts are saved to output/charts/.
"""
import argparse
import os

import matplotlib

matplotlib.use("Agg")  # draw to files, no window needed
import matplotlib.pyplot as plt
import pandas as pd

SPEED_NOTE = "speed unit assumed km/h"


def save(fig, out_dir, name):
    path = os.path.join(out_dir, name)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print("Saved", path)


def main():
    p = argparse.ArgumentParser(description="Make charts from corridor_stats.csv")
    p.add_argument("--csv", default="output/corridor_stats.csv")
    p.add_argument("--out", default="output/charts")
    p.add_argument("--top", type=int, default=5, help="how many busiest corridors in chart 1")
    p.add_argument("--min-readings", type=int, default=500,
                   help="ignore corridors with fewer total readings in chart 3")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)

    df = pd.read_csv(args.csv, dtype={"corridor": str},
                     parse_dates=["window_start", "window_end"])
    df["valid"] = df["readings"] - df["invalid_readings"]
    df["speed_x_valid"] = df["avg_speed"].fillna(0) * df["valid"]
    print("Loaded %d rows, %d corridors, %s -> %s" % (
        len(df), df["corridor"].nunique(), df["window_start"].min(), df["window_end"].max()))

    # Corridor "0" is probably idle/unassigned buses, so it is kept out of the
    # per-corridor charts and shown separately where it matters.
    main_df = df[df["corridor"] != "0"]
    zero_df = df[df["corridor"] == "0"]

    # 1. Average speed over time for the busiest corridors
    top = main_df.groupby("corridor")["readings"].sum().nlargest(args.top).index
    pivot = (main_df[main_df["corridor"].isin(top)]
             .pivot(index="window_start", columns="corridor", values="avg_speed"))
    fig, ax = plt.subplots(figsize=(10, 5))
    pivot.plot(ax=ax, marker="o", markersize=3)
    ax.set_title("Average speed per 5-minute window, %d busiest corridors" % args.top)
    ax.set_xlabel("Time (window start)")
    ax.set_ylabel("Average speed (%s)" % SPEED_NOTE)
    ax.legend(title="Corridor")
    ax.grid(alpha=0.3)
    save(fig, args.out, "1_speed_over_time.png")

    # 2. Share of slow readings over time (corridor 0 shown separately)
    def slow_share(d):
        g = d.groupby("window_start")[["slow_readings", "valid"]].sum()
        return 100.0 * g["slow_readings"] / g["valid"]

    fig, ax = plt.subplots(figsize=(10, 5))
    slow_share(main_df).plot(ax=ax, label="Assigned corridors (not 0)")
    slow_share(zero_df).plot(ax=ax, label='Corridor "0" (probably idle/unassigned)')
    ax.set_title("Share of slow readings over time")
    ax.set_xlabel("Time (window start)")
    ax.set_ylabel("Slow readings (%)  [speed below the slow threshold]")
    ax.legend()
    ax.grid(alpha=0.3)
    save(fig, args.out, "2_slow_share_over_time.png")

    # 3. Slowest corridors over the whole period (weighted by valid readings)
    g = main_df.groupby("corridor").agg(
        readings=("readings", "sum"), valid=("valid", "sum"), sv=("speed_x_valid", "sum"))
    g = g[g["readings"] >= args.min_readings]
    g["avg_speed"] = g["sv"] / g["valid"]
    slowest = g.nsmallest(10, "avg_speed").sort_values("avg_speed", ascending=False)
    fig, ax = plt.subplots(figsize=(8, 5))
    slowest["avg_speed"].plot.barh(ax=ax)
    ax.set_title("10 slowest corridors (at least %d readings)" % args.min_readings)
    ax.set_xlabel("Average speed over the whole period (%s)" % SPEED_NOTE)
    ax.set_ylabel("Corridor")
    ax.grid(axis="x", alpha=0.3)
    save(fig, args.out, "3_slowest_corridors.png")

    # 4. Data volume over time
    fig, ax = plt.subplots(figsize=(10, 5))
    df.groupby("window_start")["readings"].sum().plot(ax=ax)
    ax.set_title("GPS readings per 5-minute window (all corridors)")
    ax.set_xlabel("Time (window start)")
    ax.set_ylabel("Readings")
    ax.grid(alpha=0.3)
    save(fig, args.out, "4_readings_over_time.png")


if __name__ == "__main__":
    main()
