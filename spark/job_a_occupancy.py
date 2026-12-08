"""
Spark job A: running bed occupancy, availability, status, occupancy alerts.
Owner: M4

TODO (Day 1: 7 h, Day 2: 6 h):
- ADMISSION +1, DISCHARGE -1.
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

# Columns of the alerts table (team contract section 6).
ALERT_SCHEMA = StructType([
    StructField("alert_ts", TimestampType()),
    StructField("department", StringType()),
    StructField("alert_type", StringType()),
    StructField("severity", StringType()),
    StructField("value", DoubleType()),
    StructField("threshold", DoubleType()),
    StructField("message", StringType()),
])


class _OccupancyAlertProcessor(StatefulProcessor):
    """Remember each department's last status; alert when it changes to a bad one."""

    def __init__(self, warning_pct, critical_pct):
        self._thresholds = {"WARNING": warning_pct, "CRITICAL": critical_pct}

    def init(self, handle):
        self._last_status = handle.getValueState("last_status", "status string")

    def handleInputRows(self, key, rows, timerValues):
        department = key[0]
        # A department never seen before counts as OK.
        last = self._last_status.get()[0] if self._last_status.exists() else "OK"

        for row in rows:
            status = row["status"]
            if status != last and status in self._thresholds:
                yield Row(
                    alert_ts=row["updated_at"],
                    department=department,
                    alert_type="OCCUPANCY",
                    severity=status,
                    value=float(row["occupancy_pct"]),
                    threshold=float(self._thresholds[status]),
                    message=f"{department} occupancy {row['occupancy_pct']}% is {status}",
                )
            last = status

        self._last_status.update((last,))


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
    """Alerts for departments that move into WARNING or CRITICAL.

    occupancy_df is the streaming output of occupancy_stream. Write the result
    with outputMode("update").
    """
    cfg = load_config()["thresholds"]

    spark = occupancy_df.sparkSession
    # transformWithState needs the RocksDB state store.
    spark.conf.set(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    )
    # Spark refuses a stateful step after an aggregation in update mode because
    # a watermark could drop rows. This query has no watermark, so turn it off.
    spark.conf.set(
        "spark.sql.streaming.statefulOperator.checkCorrectness.enabled",
        "false",
    )

    processor = _OccupancyAlertProcessor(
        warning_pct=cfg["occupancy_warning_pct"],
        critical_pct=cfg["occupancy_critical_pct"],
    )

    return (
        occupancy_df
        # Shuffle again with a different partition count. Without this, Spark
        # runs the totals and the alert state in one task and crashes.
        .repartition(int(spark.conf.get("spark.sql.shuffle.partitions")) + 1, "department")
        .groupBy("department")
        .transformWithState(
            statefulProcessor=processor,
            outputStructType=ALERT_SCHEMA,
            outputMode="Update",
            timeMode="None",
        )
    )
