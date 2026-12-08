"""
Launcher for Spark Job B (waits and patterns). Owner: M6.
Put this code in: spark/run_job_b.py  (replace the whole stub)
Run it with:      py spark\\run_job_b.py

What it does:
  Kafka hospital.clean.wait_times
    -> M5 wait_stats_stream   -> wait_stats table
    -> M5 wait_alerts_stream  -> alerts table
  Kafka hospital.clean.patient_flow
    -> M5 flow_by_hour_stream -> flow_by_hour table

Query names and checkpoint folders follow the contract:
job_b_wait_stats, job_b_wait_alerts, job_b_flow_by_hour,
checkpoint <checkpoint_dir>/<name>. Trigger 10 seconds,
shuffle partitions 4 (M5 Day 2 Task 4 settings).
Start this BEFORE the producer: read_kafka uses latest offsets.
"""

import os
import sys
from pathlib import Path

# Lets "python spark/run_job_x.py" find the project packages.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from spark.common import build_spark, read_kafka
from spark.job_b_patterns import (
    flow_by_hour_stream,
    parse_patient_flow_from_kafka_value,
)
from spark.job_b_waits import (
    parse_wait_times_from_kafka_value,
    wait_alerts_stream,
    wait_stats_stream,
)
from spark.sql_writer import delete_rows, write_upsert

# Contract query names. Do not rename: checkpoints use them.
QUERY_WAIT_STATS = "job_b_wait_stats"
QUERY_WAIT_ALERTS = "job_b_wait_alerts"
QUERY_FLOW = "job_b_flow_by_hour"

TRIGGER_SECONDS = 10
SHUFFLE_PARTITIONS = 4


def settings():
    """Topics, checkpoint folder and trigger from shared settings.
    Falls back to the contract values outside the repo."""
    try:
        from config.settings import load_config

        cfg = load_config()
        return {
            "wait_topic": cfg["kafka"]["topics"]["clean_wait_times"],
            "flow_topic": cfg["kafka"]["topics"]["clean_patient_flow"],
            "checkpoint_dir": cfg["spark"]["checkpoint_dir"],
            "trigger_seconds": cfg["spark"].get("trigger_seconds", TRIGGER_SECONDS),
            "shuffle_partitions": cfg["spark"].get(
                "shuffle_partitions", SHUFFLE_PARTITIONS),
        }
    except ImportError:
        return {
            "wait_topic": "hospital.clean.wait_times",
            "flow_topic": "hospital.clean.patient_flow",
            "checkpoint_dir": "C:/tmp/checkpoints",
            "trigger_seconds": TRIGGER_SECONDS,
            "shuffle_partitions": SHUFFLE_PARTITIONS,
        }


def make_writer(table, keys):
    """The foreachBatch function for one table.

    Skip empty batches, log batch id and row count, and re-raise
    a failed write so Spark marks the batch failed and retries it
    instead of silently losing rows.
    """
    def write_batch(batch_df, batch_id):
        row_count = batch_df.count()
        print(f"[{table}] batch {batch_id}: {row_count} rows")
        if row_count == 0:
            return
        try:
            write_upsert(batch_df, table, keys)
        except Exception as error:
            print(f"[{table}] batch {batch_id} failed: {error}. "
                  "Re-raising so Spark retries.")
            raise

    return write_batch


def make_wait_alert_writer():
    """foreachBatch for wait alerts in update mode.

    Append mode never alerts the final windows of a finite replay
    (ground truth 305, append 291). Update mode emits every changed
    window, including the last ones; WARNING rows are upserted and
    OK rows delete any partial-window alert that no longer breaches,
    so the final alerts table is exact.
    """
    def write_batch(batch_df, batch_id):
        print(f"[alerts] batch {batch_id}: {batch_df.count()} rows")
        breach = batch_df.filter("severity = 'WARNING'")
        stale = batch_df.filter("severity = 'OK'").select(
            "alert_ts", "department", "alert_type")
        if not breach.isEmpty():
            write_upsert(breach, "alerts",
                         ["alert_ts", "department", "alert_type"])
        if not stale.isEmpty():
            delete_rows(stale, "alerts",
                        ["alert_ts", "department", "alert_type"])

    return write_batch


def build_queries(waits_df, events_df):
    """The three Job B result streams and where each one goes.
    waits_df/events_df are already parsed. Returns
    (query_name, dataframe, table, keys) tuples."""
    stats_df = wait_stats_stream(waits_df)
    return [
        (QUERY_WAIT_STATS, stats_df,
         "wait_stats", ["window_start", "department"]),
        (QUERY_WAIT_ALERTS, wait_alerts_stream(stats_df),
         "alerts", ["alert_ts", "department", "alert_type"]),
        (QUERY_FLOW, flow_by_hour_stream(events_df),
         "flow_by_hour", ["day_of_week", "hour_of_day", "department"]),
    ]


def checkpoint_path(checkpoint_dir, query_name):
    """Contract rule: <checkpoint_dir>/<query_name>."""
    return os.path.join(checkpoint_dir, query_name)


def start_query(df, query_name, table, keys, cfg):
    """Start one streaming query writing into SQL Server.

    Output mode update: window statistics and hour counts are
    running totals, so each micro-batch sends changed rows only.
    write_upsert MERGEs them on the key, so no duplicates.
    Wait alerts use update + reconciliation (make_wait_alert_writer):
    append would miss the final windows of a finite replay.
    """
    writer = (make_wait_alert_writer()
              if query_name == QUERY_WAIT_ALERTS
              else make_writer(table, keys))
    return (
        df.writeStream
        .queryName(query_name)
        .outputMode("update")
        .foreachBatch(writer)
        .option("checkpointLocation",
                checkpoint_path(cfg["checkpoint_dir"], query_name))
        .trigger(processingTime=f"{cfg['trigger_seconds']} seconds")
        .start()
    )


def main():
    cfg = settings()
    # App name must contain "job-b": read_kafka uses it to pick
    # the spark-job-b consumer group.
    spark = build_spark("hospital-job-b")
    spark.conf.set("spark.sql.shuffle.partitions",
                   str(cfg["shuffle_partitions"]))
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    waits_df = parse_wait_times_from_kafka_value(
        read_kafka(spark, cfg["wait_topic"]))
    events_df = parse_patient_flow_from_kafka_value(
        read_kafka(spark, cfg["flow_topic"]))

    queries = [
        start_query(df, name, table, keys, cfg)
        for name, df, table, keys in build_queries(waits_df, events_df)
    ]
    print("Job B running:", ", ".join(q.name for q in queries))
    for query in queries:
        query.awaitTermination()


if __name__ == "__main__":
    main()
