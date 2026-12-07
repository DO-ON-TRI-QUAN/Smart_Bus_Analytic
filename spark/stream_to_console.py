#!/usr/bin/env python3
"""Step 2: read bus GPS messages from Kafka with Spark Structured Streaming,
parse the JSON, and log what was received. No analytics yet.

Run inside the spark container with spark-submit (see the commands in the chat).
Logs go to the console and to /opt/output/spark_job.log (= ./output/ on the host).
"""
import argparse
import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Shape of the JSON messages sent by producer.py
SCHEMA = (
    "bus_code STRING, trip_id STRING, gps_datetime STRING, location STRING, "
    "dtd DOUBLE, corridor STRING, longitude DOUBLE, latitude DOUBLE, "
    "speed DOUBLE, course LONG, color STRING"
)


def setup_logging(log_file):
    os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    log = logging.getLogger("spark_job")
    log.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file)):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    return log


def main():
    p = argparse.ArgumentParser(description="Read bus GPS data from Kafka with Spark")
    p.add_argument("--bootstrap", default="kafka:19092")
    p.add_argument("--topic", default="bus-gps")
    p.add_argument("--starting-offsets", default="earliest",
                   help="earliest or latest (only used when there is no checkpoint yet)")
    p.add_argument("--max-per-batch", type=int, default=5000,
                   help="max Kafka messages per micro-batch (keeps memory use small)")
    p.add_argument("--checkpoint", default="/opt/checkpoints/console")
    p.add_argument("--once", action="store_true",
                   help="process everything currently in the topic, then stop")
    p.add_argument("--log-file", default="/opt/output/spark_job.log")
    args = p.parse_args()

    log = setup_logging(args.log_file)
    log.info("Settings: %s", vars(args))

    spark = (SparkSession.builder
             .appName("bus-stream-console")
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
              .select(F.col("partition"), F.col("offset"),
                      F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
              .select("partition", "offset", "d.*")
              .withColumn("event_time", F.to_timestamp("gps_datetime", "yyyy-MM-dd HH:mm:ss")))

    totals = {"batches": 0, "rows": 0, "bad": 0}

    def process_batch(batch_df, batch_id):
        batch_df.persist()
        try:
            s = batch_df.agg(
                F.count("*").alias("n"),
                F.sum(F.when(F.col("bus_code").isNull(), 1).otherwise(0)).alias("bad"),
                F.min("event_time").alias("t0"),
                F.max("event_time").alias("t1"),
            ).first()
            if s["n"] == 0:
                log.info("Batch %d: no new rows", batch_id)
                return

            totals["batches"] += 1
            totals["rows"] += s["n"]
            totals["bad"] += s["bad"]
            log.info("Batch %d: %d rows (%d unparseable) | data time %s -> %s | total so far: %d",
                     batch_id, s["n"], s["bad"], s["t0"], s["t1"], totals["rows"])

            per_partition = {
                r["partition"]: "%d rows, last offset %d" % (r["n"], r["max_offset"])
                for r in batch_df.groupBy("partition")
                .agg(F.count("*").alias("n"), F.max("offset").alias("max_offset"))
                .collect()
            }
            log.info("Batch %d: per Kafka partition: %s", batch_id, per_partition)

            if totals["batches"] == 1:
                for row in batch_df.limit(3).collect():
                    log.info("Sample row: %s", row.asDict())
        finally:
            batch_df.unpersist()

    writer = (parsed.writeStream
              .foreachBatch(process_batch)
              .option("checkpointLocation", args.checkpoint))
    if args.once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")

    query = writer.start()
    log.info("Streaming query started (id=%s, mode=%s)", query.id,
             "once" if args.once else "continuous")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        log.warning("Interrupted by user, stopping the query")
        query.stop()
    finally:
        log.info("DONE: batches=%d rows=%d unparseable=%d",
                 totals["batches"], totals["rows"], totals["bad"])
        spark.stop()


if __name__ == "__main__":
    main()
