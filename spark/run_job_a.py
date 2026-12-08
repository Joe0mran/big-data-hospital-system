"""
Launcher for Spark Job A (bed occupancy). Owner: M6.
Put this code in: spark/run_job_a.py  (replace the whole stub)
Run it with:      py spark\\run_job_a.py

What it does:
  Kafka hospital.clean.patient_flow
    -> parse events
    -> M4 occupancy_stream  -> bed_occupancy_current table
    -> M4 alerts_stream     -> alerts table

Query names and checkpoint folders follow the contract:
job_a_occupancy, job_a_alerts, checkpoint <checkpoint_dir>/<name>.
Trigger every 10 seconds, shuffle partitions 4.
Start this BEFORE the producer: read_kafka uses latest offsets,
so events sent before the job starts are not read.
"""

import os
import sys
from pathlib import Path

# Lets "python spark/run_job_x.py" find the project packages.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from spark.common import PATIENT_FLOW_SCHEMA, build_spark, read_kafka
from spark.job_a_occupancy import alerts_stream, occupancy_stream
from spark.sql_writer import jdbc_settings, write_upsert

# Contract query names. Do not rename: checkpoints use them.
QUERY_OCCUPANCY = "job_a_occupancy"
QUERY_ALERTS = "job_a_alerts"

TRIGGER_SECONDS = 10
SHUFFLE_PARTITIONS = 4


def settings():
    """Topic, checkpoint folder and trigger from shared settings.
    Falls back to the contract values outside the repo."""
    try:
        from config.settings import load_config

        cfg = load_config()
        return {
            "topic": cfg["kafka"]["topics"]["clean_patient_flow"],
            "checkpoint_dir": cfg["spark"]["checkpoint_dir"],
            "trigger_seconds": cfg["spark"].get("trigger_seconds", TRIGGER_SECONDS),
            "shuffle_partitions": cfg["spark"].get(
                "shuffle_partitions", SHUFFLE_PARTITIONS),
        }
    except ImportError:
        return {
            "topic": "hospital.clean.patient_flow",
            "checkpoint_dir": "C:/tmp/checkpoints",
            "trigger_seconds": TRIGGER_SECONDS,
            "shuffle_partitions": SHUFFLE_PARTITIONS,
        }


def parse_events(kafka_df):
    """Kafka key/value rows in, typed clean events out.

    value is the JSON text of one clean patient_flow event.
    from_json with M4's schema turns it into real columns.
    """
    kafka_df.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    events = kafka_df.select(
        F.from_json(F.col("value").cast(StringType()),
                    PATIENT_FLOW_SCHEMA).alias("e")
    ).select("e.*")
    return events.withColumn(
        "event_ts", F.try_to_timestamp(F.col("event_ts")))


def load_department_ref(spark):
    """department_ref from SQL Server: total_beds and
    starting_occupied per department (seeded by sql/03)."""
    url, properties = jdbc_settings()
    return (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", "dbo.department_ref")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .load()
    )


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


def build_queries(events_df, ref_df):
    """The two Job A result streams and where each one goes.
    Returns (query_name, dataframe, table, keys) tuples."""
    occupancy_df = occupancy_stream(events_df, ref_df)
    return [
        (QUERY_OCCUPANCY, occupancy_df,
         "bed_occupancy_current", ["department"]),
        (QUERY_ALERTS, alerts_stream(events_df, ref_df),
         "alerts", ["alert_ts", "department", "alert_type"]),
    ]


def checkpoint_path(checkpoint_dir, query_name):
    """Contract rule: <checkpoint_dir>/<query_name>."""
    return os.path.join(checkpoint_dir, query_name)


def start_query(df, query_name, table, keys, cfg):
    """Start one streaming query writing into SQL Server.

    Output mode update: occupancy is a running total per
    department, so each micro-batch sends the changed rows only.
    write_upsert MERGEs them on the key, so no duplicates.
    """
    return (
        df.writeStream
        .queryName(query_name)
        .outputMode("update")
        .foreachBatch(make_writer(table, keys))
        .option("checkpointLocation",
                checkpoint_path(cfg["checkpoint_dir"], query_name))
        .trigger(processingTime=f"{cfg['trigger_seconds']} seconds")
        .start()
    )


def main():
    cfg = settings()
    # App name must contain "job-a": read_kafka uses it to pick
    # the spark-job-a consumer group.
    spark = build_spark("hospital-job-a")
    spark.conf.set("spark.sql.shuffle.partitions",
                   str(cfg["shuffle_partitions"]))
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    events_df = parse_events(read_kafka(spark, cfg["topic"]))
    ref_df = load_department_ref(spark)

    queries = [
        start_query(df, name, table, keys, cfg)
        for name, df, table, keys in build_queries(events_df, ref_df)
    ]
    print("Job A running:", ", ".join(q.name for q in queries))
    for query in queries:
        query.awaitTermination()


if __name__ == "__main__":
    main()
