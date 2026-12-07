"""
Spark Job B, Day 2 Task 1 + Task 4 settings. Owner: M5 (Mohannad).
Put this code in: spark/job_b_patterns.py  (replace the whole stub)

Task 1: count admissions and discharges per department,
        by weekday and hour of the event time.
Task 4: streaming settings at the bottom (trigger, checkpoints).

Honest expectation: admissions in this dataset are spread almost
evenly over hours and weekdays, so the live result will look flat.
That is the real answer, not a bug. Report the real numbers.
"""

import os

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# --- The contract numbers, in one place -----------------------------------
WATERMARK = "1 hour"          # same as Day 1, bounds duplicate state
TRIGGER_SECONDS = 10          # Task 4: a micro-batch every 10 seconds
SHUFFLE_PARTITIONS = 4        # Task 4: small data, 4 is enough
CHECKPOINT_DIR = "C:/tmp/checkpoints"

# One checkpoint folder per query, names fixed by the contract.
QUERY_NAMES = ["job_b_wait_stats", "job_b_wait_alerts", "job_b_flow_by_hour"]

DEPARTMENTS = [
    "EMERGENCY", "ICU", "CARDIOLOGY", "NEUROLOGY", "ONCOLOGY",
    "ORTHOPEDICS", "GENERAL_SURGERY", "GYNECOLOGY", "PEDIATRICS",
    "DERMATOLOGY",
]

# Shape of one clean patient_flow event. Inside the repo, use M4's
# schema from spark/common.py. Outside the repo, use this identical copy.
try:
    from spark.common import PATIENT_FLOW_SCHEMA
except Exception:
    PATIENT_FLOW_SCHEMA = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("department", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("total_beds", IntegerType(), True),
        StructField("processed_ts", StringType(), True),
    ])


# --- Task 1, step 1: parse patient_flow events ------------------------------
def parse_patient_flow(df):
    """Text columns in, typed columns out, bad rows dropped.

    Input columns: event_id, event_type, patient_id, department,
    event_ts, total_beds, processed_ts (times still text).
    event_type is ADMISSION or DISCHARGE only. A "Transferred"
    patient is a normal DISCHARGE in the contract.
    """
    # All contract times are UTC. Without this, hour() on a Cairo PC
    # returns Cairo time and counts land in the wrong hour.
    df.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")

    # try_to_timestamp, not to_timestamp: to_timestamp crashes the
    # whole batch on one bad time. try_ gives null, filter drops it.
    parsed = (
        df.withColumn("event_ts", F.try_to_timestamp(F.col("event_ts")))
          .withColumn("processed_ts", F.try_to_timestamp(F.col("processed_ts")))
          .withColumn("total_beds", F.col("total_beds").cast(IntegerType()))
    )

    if parsed.isStreaming:
        parsed = parsed.withWatermark("event_ts", WATERMARK)

    valid = (
        parsed.filter(F.col("event_id").isNotNull() & (F.col("event_id") != ""))
              .filter(F.col("patient_id").isNotNull() & (F.col("patient_id") != ""))
              .filter(F.col("event_type").isin("ADMISSION", "DISCHARGE"))
              .filter(F.col("department").isin(DEPARTMENTS))
              .filter(F.col("event_ts").isNotNull())
              .filter(F.col("total_beds").isNotNull() & (F.col("total_beds") > 0))
              .dropDuplicates(["event_id"])
    )
    return valid.select(
        "event_id", "event_type", "patient_id", "department",
        "event_ts", "total_beds", "processed_ts",
    )


def parse_patient_flow_from_kafka_value(kafka_df):
    """Same as above, starting from M4's read_kafka() output.

    read_kafka gives columns key and value; value is the JSON text
    of one clean event. from_json turns that text into real columns.
    Topic: hospital.clean.patient_flow. App name must contain "job-b".
    """
    events = kafka_df.select(
        F.from_json(F.col("value").cast(StringType()), PATIENT_FLOW_SCHEMA).alias("e")
    ).select("e.*")
    return parse_patient_flow(events)


# --- Task 1, step 2: count by weekday and hour ------------------------------
def flow_by_hour_stream(events_df):
    """Admissions and discharges per department, by weekday and hour.

    Input: parse_patient_flow output.
    Output columns are exactly the flow_by_hour table columns:
    day_of_week (1 = Sunday ... 7 = Saturday), hour_of_day (0-23 UTC),
    department, admissions, discharges.
    Launcher output mode: update. Only 7 x 24 x 10 = 1,680 possible
    groups, so streaming state stays small.
    """
    events_df.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    return (
        events_df
        .withColumn("day_of_week", F.dayofweek(F.col("event_ts")))
        .withColumn("hour_of_day", F.hour(F.col("event_ts")))
        # One group per (weekday, hour, department). Wide transformation.
        .groupBy("day_of_week", "hour_of_day", "department")
        .agg(
            # Count 1 for each ADMISSION, 0 otherwise, then add up.
            F.sum(F.when(F.col("event_type") == "ADMISSION", 1).otherwise(0))
             .cast(IntegerType()).alias("admissions"),
            F.sum(F.when(F.col("event_type") == "DISCHARGE", 1).otherwise(0))
             .cast(IntegerType()).alias("discharges"),
        )
        .select("day_of_week", "hour_of_day", "department",
                "admissions", "discharges")
    )


# --- Task 4: streaming tuning settings --------------------------------------
def streaming_settings():
    """Settings M6's launcher must use for every Job B query.

    Trigger 10 seconds: Spark processes a micro-batch every 10s,
    not as fast as it can. Shuffle partitions 4: default 200 is
    wasteful for this data size. One checkpoint folder per query:
    if a query restarts, it resumes from its checkpoint instead of
    re-reading everything and duplicating rows.
    To record rows/sec: run the replay, open Spark UI at
    http://localhost:4040 -> Structured Streaming tab, read
    "Process Rate" (rows/sec) for each query.
    """
    return {
        "trigger_seconds": TRIGGER_SECONDS,
        "shuffle_partitions": SHUFFLE_PARTITIONS,
        "checkpoint_paths": {
            name: os.path.join(CHECKPOINT_DIR, name) for name in QUERY_NAMES
        },
    }
