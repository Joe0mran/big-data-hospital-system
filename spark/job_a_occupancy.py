"""
Spark job A: running bed occupancy, availability, status, occupancy alerts.
Owner: M4

TODO (Day 1: 7 h, Day 2: 6 h):
- ADMISSION +1, DISCHARGE -1, TRANSFER -1 source and +1 destination (explode into two rows).
- Group by department, sum, add starting_occupied from department_ref (update mode).
- available = total_beds - occupied; occupancy_pct; clamp 0..total_beds; status OK / WARNING / CRITICAL.
- Alerts only when a department moves into WARNING or CRITICAL.
Expose functions that return DataFrames so M6's run_job_a.py can write them:
"""

from pyspark.sql import functions as F
from pyspark.sql import Row
from pyspark.sql.streaming import StatefulProcessor
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from config.settings import load_config

def occupancy_stream(events_df, ref_df):
    cfg = load_config()
    thresholds = cfg["thresholds"]
    warning_pct = thresholds["occupancy_warning_pct"]
    critical_pct = thresholds["occupancy_critical_pct"]

    deltas = (
        events_df
        .filter(F.col("event_type").isin("ADMISSION", "DISCHARGE"))
        .withColumn(
            "bed_delta",
            F.when(F.col("event_type") == "ADMISSION", 1).otherwise(-1),
        )
    )

    net_events = (
        deltas
        .groupBy("department")
        .agg(F.sum("bed_delta").alias("net_change"))
    )

    with_reference = net_events.join(
        ref_df.select("department", "total_beds", "starting_occupied"),
        on="department",
        how="inner",
    )

    raw_occupied = (
        F.col("starting_occupied") + F.col("net_change")
    )
    occupied = F.greatest(
        F.lit(0),
        F.least(raw_occupied, F.col("total_beds")),
    )
    occupancy_pct = F.when(
        F.col("total_beds") > 0,
        F.round(occupied / F.col("total_beds") * 100, 2),
    ).otherwise(F.lit(0.0))

    return with_reference.select(
        "department",
        occupied.alias("occupied"),
        "total_beds",
        (F.col("total_beds") - occupied).alias("available"),
        occupancy_pct.alias("occupancy_pct"),
        F.when(occupancy_pct < warning_pct, "OK")
         .when(occupancy_pct < critical_pct, "WARNING")
         .otherwise("CRITICAL")
         .alias("status"),
        F.when(raw_occupied != occupied, 1)
         .otherwise(0)
         .alias("clamp_count"),
        F.current_timestamp().alias("updated_at"),
    )


def alerts_stream(occupancy_df):
    cfg = load_config()["thresholds"]

    processor = _OccupancyAlertProcessor(
        warning_pct=cfg["occupancy_warning_pct"],
        critical_pct=cfg["occupancy_critical_pct"],
    )

    return (
        occupancy_df
        .groupBy("department")
        .transformWithState(
            statefulProcessor=processor,
            outputStructType=ALERT_SCHEMA,
            outputMode="Append",
            timeMode="None",
        )
    )

def alerts_stream(occupancy_df):
    raise NotImplementedError
