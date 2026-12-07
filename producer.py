#!/usr/bin/env python3
"""Replay the Transjakarta bus GPS CSV into a Kafka topic.

Steps: load CSV -> drop exact duplicates -> sort by gps_datetime ->
send each row as a JSON message (key = bus_code), paced by --speedup.
Everything important is logged to the console and to logs/producer.log.
"""
import argparse
import json
import logging
import os
import sys
import time

import pandas as pd
from kafka import KafkaProducer

TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def setup_logging(log_file):
    os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    log = logging.getLogger("producer")
    log.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file)):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    return log


def load_data(path, limit, log):
    log.info("Reading %s", path)
    df = pd.read_csv(path)
    log.info("Loaded %d rows", len(df))

    before = len(df)
    df = df.drop_duplicates()
    log.info("Dropped %d exact duplicate rows, %d remain", before - len(df), len(df))

    df["gps_datetime"] = pd.to_datetime(df["gps_datetime"])
    df = df.sort_values("gps_datetime", kind="stable").reset_index(drop=True)
    log.info("Sorted by gps_datetime: %s -> %s",
             df["gps_datetime"].iloc[0], df["gps_datetime"].iloc[-1])

    if limit:
        df = df.head(limit)
        log.info("Limited to the first %d rows (--limit)", len(df))
    return df


def to_records(df):
    """Convert rows to JSON-friendly dicts (timestamp as text, NaN as null)."""
    out = df.assign(gps_datetime=df["gps_datetime"].dt.strftime(TIME_FORMAT)).astype(object)
    out = out.where(out.notna(), None)
    return out.to_dict("records")


def main():
    p = argparse.ArgumentParser(description="Replay bus GPS data into Kafka")
    p.add_argument("--file", default="data/bus_gps_dataset.csv", help="path to the CSV file")
    p.add_argument("--topic", default="bus-gps")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--speedup", type=float, default=60.0,
                   help="replay speed vs real time (60 = 60x faster, 0 = as fast as possible)")
    p.add_argument("--limit", type=int, default=0, help="only send the first N rows (0 = all)")
    p.add_argument("--report-every", type=float, default=5.0, help="seconds between progress logs")
    p.add_argument("--log-file", default="logs/producer.log")
    args = p.parse_args()

    log = setup_logging(args.log_file)
    log.info("Settings: %s", vars(args))

    df = load_data(args.file, args.limit, log)
    offsets = (df["gps_datetime"] - df["gps_datetime"].iloc[0]).dt.total_seconds().to_numpy()
    records = to_records(df)

    try:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            linger_ms=20,
            retries=5,
        )
    except Exception as exc:  # most likely: no broker reachable
        log.error("Cannot create Kafka producer for %s (is the container running?): %s",
                  args.bootstrap, exc)
        sys.exit(1)
    log.info("Connected to Kafka at %s, sending to topic '%s'", args.bootstrap, args.topic)

    stats = {"sent": 0, "acked": 0, "failed": 0}

    def on_success(_metadata):
        stats["acked"] += 1

    def on_error(exc):
        stats["failed"] += 1
        log.error("Delivery failed: %s", exc)

    start = time.monotonic()
    last_report = start
    try:
        for i, (rec, offset) in enumerate(zip(records, offsets)):
            if args.speedup > 0:
                wait = start + offset / args.speedup - time.monotonic()
                if wait > 0.01:
                    time.sleep(wait)

            producer.send(args.topic, key=rec["bus_code"], value=rec) \
                .add_callback(on_success).add_errback(on_error)
            stats["sent"] += 1
            if i < 3:
                log.info("Sample message %d: %s", i + 1, rec)

            now = time.monotonic()
            if now - last_report >= args.report_every:
                log.info("Progress: sent=%d acked=%d failed=%d | data time=%s | %.0f msg/s",
                         stats["sent"], stats["acked"], stats["failed"],
                         rec["gps_datetime"], stats["sent"] / (now - start))
                last_report = now
    except KeyboardInterrupt:
        log.warning("Interrupted by user, flushing pending messages")
    finally:
        producer.flush()
        producer.close()
        elapsed = time.monotonic() - start
        log.info("DONE: sent=%d acked=%d failed=%d in %.1fs (%.0f msg/s)",
                 stats["sent"], stats["acked"], stats["failed"], elapsed,
                 stats["sent"] / elapsed if elapsed else 0)


if __name__ == "__main__":
    main()
