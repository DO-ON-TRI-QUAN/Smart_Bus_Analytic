    #!/usr/bin/env python3
"""Step 3: clean the bus GPS stream and compute per-corridor statistics.

Reads from Kafka, parses JSON, flags bad readings (outlier speed/coordinates),
and aggregates per corridor in tumbling time windows (event time).
Results are logged per batch and written to /opt/output/corridor_stats.csv
(= ./output/corridor_stats.csv on the host). Run inside the spark container.
"""
import argparse
import csv
import logging
import os
import statistics
import sys
from collections import defaultdict
from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SCHEMA = (
    "bus_code STRING, trip_id STRING, gps_datetime STRING, location STRING, "
    "dtd DOUBLE, corridor STRING, longitude DOUBLE, latitude DOUBLE, "
    "speed DOUBLE, course LONG, color STRING"
)

# ---- Cleaning rules (adjust here). Speed unit is ASSUMED to be km/h. ----
MAX_SPEED = 100.0              # readings above this are treated as GPS errors
LAT_RANGE = (-6.8, -5.9)       # rough bounding box around Jakarta
LON_RANGE = (106.5, 107.2)
SLOW_SPEED = 5.0               # "slow" = below this speed (same unit as speed)

CSV_COLUMNS = ["window_start", "window_end", "corridor", "readings",
               "invalid_readings", "active_buses", "avg_speed", "slow_readings"]


def setup_logging(log_file):
    os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    log = logging.getLogger("bus_analytics")
    log.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file)):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    return log


def write_csv(stats, path):
    """Write the latest value of every (window, corridor) group to a CSV file."""
    tmp = path + ".tmp"
    with open(tmp, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(CSV_COLUMNS)
        for (start, corridor), v in sorted(stats.items(), key=lambda kv: (kv[0][0], str(kv[0][1]))):
            avg = None if v["avg_speed"] is None else round(v["avg_speed"], 2)
            w.writerow([start, v["window_end"], corridor, v["readings"], v["invalid_readings"],
                        v["active_buses"], avg, v["slow_readings"]])
    os.replace(tmp, path)


def invalid_reason(speed, lat, lon):
    """Comma-separated reasons why a reading is invalid ('' when it is valid).

    Mirrors the is_valid rule below, so a reading has a reason if and only if
    it is flagged invalid. Unparseable messages end up as 'missing_values'.
    """
    missing = speed.isNull() | lat.isNull() | lon.isNull()
    return F.concat_ws(
        ",",
        F.when(missing, "missing_values"),
        F.when(~speed.between(0, MAX_SPEED), "speed_out_of_range"),
        F.when(~(lat.between(*LAT_RANGE) & lon.between(*LON_RANGE)), "position_out_of_area"),
    )


def parse_duration(text):
    """Turn '5 minutes' / '2 minutes' / '30 seconds' into a timedelta."""
    number, unit = text.split()
    number = float(number)
    unit = unit.lower().rstrip("s")
    return {"second": timedelta(seconds=number),
            "minute": timedelta(minutes=number),
            "hour": timedelta(hours=number)}[unit]


def evaluate_quality(stats, window_len, watermark_len, n_base, threshold, all_closed=False):
    """Compare each completed window's total readings with the recent median.

    A window counts as completed once the stream has moved far enough past it
    that Spark will no longer change it (window end + watermark). With
    all_closed=True (stream fully consumed) every window is judged.
    Windows with no rows at all count as 0 readings.
    """
    totals = defaultdict(int)
    for (start, _corridor), v in stats.items():
        totals[start] += v["readings"]
    if not totals:
        return []

    first, latest = min(totals), max(totals)
    cutoff = latest if all_closed else latest - watermark_len - window_len
    rows, history = [], []
    t = first
    while t <= cutoff:
        total = totals.get(t, 0)
        baseline = statistics.median(history[-n_base:]) if len(history) >= n_base else None
        ratio = (total / baseline) if baseline else None
        rows.append({
            "window_start": t,
            "window_end": t + window_len,
            "readings": total,
            "baseline": baseline,
            "ratio": ratio,
            "flagged": ratio is not None and ratio < threshold,
        })
        history.append(total)
        t += window_len
    return rows


def write_quality_csv(rows, path):
    tmp = path + ".tmp"
    with open(tmp, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["window_start", "window_end", "readings", "baseline_median",
                    "ratio", "flagged"])
        for r in rows:
            w.writerow([r["window_start"], r["window_end"], r["readings"],
                        "" if r["baseline"] is None else round(r["baseline"]),
                        "" if r["ratio"] is None else round(r["ratio"], 3),
                        int(r["flagged"])])
    os.replace(tmp, path)


def main():
    p = argparse.ArgumentParser(description="Clean + aggregate bus GPS stream")
    p.add_argument("--bootstrap", default="kafka:19092")
    p.add_argument("--topic", default="bus-gps")
    p.add_argument("--starting-offsets", default="earliest")
    p.add_argument("--max-per-batch", type=int, default=20000)
    p.add_argument("--window", default="5 minutes", help="window length, e.g. '5 minutes'")
    p.add_argument("--watermark", default="2 minutes", help="how late data may arrive")
    p.add_argument("--checkpoint", default="/opt/checkpoints/analytics")
    p.add_argument("--output-csv", default="/opt/output/corridor_stats.csv")
    p.add_argument("--quality-csv", default="/opt/output/data_quality.csv")
    p.add_argument("--dead-letter-topic", default="bus-gps-invalid",
                   help="Kafka topic that receives invalid readings and unparseable messages")
    p.add_argument("--dl-checkpoint", default="/opt/checkpoints/dead_letter")
    p.add_argument("--gap-threshold", type=float, default=0.70,
                   help="flag a window whose total readings are below this fraction of the recent median")
    p.add_argument("--baseline-windows", type=int, default=6,
                   help="how many previous windows form the baseline median")
    p.add_argument("--once", action="store_true",
                   help="process everything currently in the topic, then stop")
    p.add_argument("--log-file", default="/opt/output/spark_analytics.log")
    args = p.parse_args()

    log = setup_logging(args.log_file)
    log.info("Settings: %s", vars(args))
    log.info("Cleaning rules: speed 0-%s, lat %s, lon %s, slow < %s",
             MAX_SPEED, LAT_RANGE, LON_RANGE, SLOW_SPEED)

    spark = (SparkSession.builder
             .appName("bus-analytics")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    log.info("Spark %s started (master=%s)", spark.version, spark.sparkContext.master)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", args.max_per_batch)
           .load())

    parsed = (raw
              .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
              .select("d.*")
              .withColumn("event_time", F.to_timestamp("gps_datetime", "yyyy-MM-dd HH:mm:ss")))

    # A reading is valid if speed and position are inside the allowed ranges.
    # Null values count as invalid.
    is_valid = F.coalesce(
        F.col("speed").between(0, MAX_SPEED)
        & F.col("latitude").between(*LAT_RANGE)
        & F.col("longitude").between(*LON_RANGE),
        F.lit(False))

    cleaned = parsed.withColumn("is_valid", is_valid)

    agg = (cleaned
           .withWatermark("event_time", args.watermark)
           .groupBy(F.window("event_time", args.window), "corridor")
           .agg(
               F.count("*").alias("readings"),
               F.sum(F.when(~F.col("is_valid"), 1).otherwise(0)).alias("invalid_readings"),
               F.avg(F.when(F.col("is_valid"), F.col("speed"))).alias("avg_speed"),
               F.approx_count_distinct(F.when(F.col("is_valid"), F.col("bus_code"))).alias("active_buses"),
               F.sum(F.when(F.col("is_valid") & (F.col("speed") < SLOW_SPEED), 1).otherwise(0)).alias("slow_readings"),
           ))

    # Latest known values for every (window start, corridor); lives on the driver.
    stats = {}

    window_len = parse_duration(args.window)
    watermark_len = parse_duration(args.watermark)
    flagged = set()  # window starts already reported as data gaps

    def check_quality(all_closed=False):
        rows = evaluate_quality(stats, window_len, watermark_len,
                                args.baseline_windows, args.gap_threshold, all_closed)
        for r in rows:
            if r["flagged"] and r["window_start"] not in flagged:
                flagged.add(r["window_start"])
                log.warning("DATA GAP: window %s - %s had %d readings (%.0f%% of the recent "
                            "median of about %d)",
                            r["window_start"], r["window_end"], r["readings"],
                            100.0 * r["ratio"], r["baseline"])
        write_quality_csv(rows, args.quality_csv)

    def process_batch(batch_df, batch_id):
        rows = batch_df.collect()  # small: only the groups updated in this batch
        if not rows:
            log.info("Batch %d: no updated windows", batch_id)
            return
        for r in rows:
            stats[(r["window"]["start"], r["corridor"])] = {
                "window_end": r["window"]["end"],
                "readings": r["readings"],
                "invalid_readings": r["invalid_readings"],
                "active_buses": r["active_buses"],
                "avg_speed": r["avg_speed"],
                "slow_readings": r["slow_readings"],
            }

        total = sum(v["readings"] for v in stats.values())
        bad = sum(v["invalid_readings"] for v in stats.values())
        log.info("Batch %d: %d groups updated | tracked groups: %d | readings=%d invalid=%d (%.2f%%)",
                 batch_id, len(rows), len(stats), total, bad, 100.0 * bad / total if total else 0)

        latest = max(k[0] for k in stats)
        slowest = sorted(
            (v["avg_speed"], str(k[1]), v["active_buses"])
            for k, v in stats.items()
            if k[0] == latest and str(k[1]) != "0"
            and v["avg_speed"] is not None and v["active_buses"] >= 3)[:3]
        log.info("Batch %d: slowest corridors (>=3 buses) in window starting %s: %s",
                 batch_id, latest,
                 [{"corridor": c, "avg_speed": round(s, 1), "buses": n} for s, c, n in slowest])

        write_csv(stats, args.output_csv)
        check_quality()

    writer = (agg.writeStream
              .outputMode("update")
              .foreachBatch(process_batch)
              .option("checkpointLocation", args.checkpoint))
    if args.once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")

    query = writer.start()
    log.info("Streaming query started (id=%s, mode=%s)", query.id,
             "once" if args.once else "continuous")

    # Second query: invalid readings (and unparseable messages) go to a
    # dead-letter topic as JSON {"reason": ..., "original": "<original message>"}.
    dead_letter = (raw
                   .select(F.col("key").cast("string").alias("key"),
                           F.col("value").cast("string").alias("original"))
                   .withColumn("d", F.from_json("original", SCHEMA))
                   .withColumn("reason", invalid_reason(F.col("d.speed"),
                                                        F.col("d.latitude"),
                                                        F.col("d.longitude")))
                   .filter(F.col("reason") != "")
                   .select("key", F.to_json(F.struct("reason", "original")).alias("value")))
    dl_writer = (dead_letter.writeStream
                 .format("kafka")
                 .option("kafka.bootstrap.servers", args.bootstrap)
                 .option("topic", args.dead_letter_topic)
                 .option("checkpointLocation", args.dl_checkpoint))
    if args.once:
        dl_writer = dl_writer.trigger(availableNow=True)
    else:
        dl_writer = dl_writer.trigger(processingTime="5 seconds")
    dl_query = dl_writer.start()
    log.info("Dead-letter query started (id=%s) -> topic '%s'", dl_query.id, args.dead_letter_topic)

    completed = False
    try:
        query.awaitTermination()
        dl_query.awaitTermination()
        completed = True
    except KeyboardInterrupt:
        log.warning("Interrupted by user, stopping the queries")
    finally:
        for q in (query, dl_query):
            if q.isActive:
                q.stop()
        if completed and args.once:
            # Topic fully consumed: the last windows are complete too, so judge them all.
            check_quality(all_closed=True)
        total = sum(v["readings"] for v in stats.values())
        bad = sum(v["invalid_readings"] for v in stats.values())
        log.info("DONE: groups=%d readings=%d invalid=%d gap_windows=%d | results in %s, %s",
                 len(stats), total, bad, len(flagged), args.output_csv, args.quality_csv)
        spark.stop()


if __name__ == "__main__":
    main()

    
