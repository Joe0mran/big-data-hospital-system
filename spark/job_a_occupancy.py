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
    """Per-event occupancy state; alert on crossing into WARNING/CRITICAL.

    Checking only the micro-batch-end total misses crossings that happen
    and undo inside one batch (ground truth 49 alerts, batch-end 0-2).
    """

    def __init__(self, warning_pct, critical_pct):
        self._thresholds = {"WARNING": warning_pct, "CRITICAL": critical_pct}

    def _status(self, occupied, total_beds):
        pct = round(occupied / total_beds * 100, 2) if total_beds else 0.0
        if pct < self._thresholds["WARNING"]:
            return pct, "OK"
        if pct < self._thresholds["CRITICAL"]:
            return pct, "WARNING"
        return pct, "CRITICAL"

    def init(self, handle):
        self._state = handle.getValueState(
            "occupancy", "occupied long, status string")

    def handleInputRows(self, key, rows, timerValues):
        department = key[0]
        rows = sorted(rows, key=lambda r: (r["event_ts"], r["event_id"]))
        if self._state.exists():
            occupied, last = self._state.get()
        else:
            occupied = int(rows[0]["starting_occupied"])
            _, last = self._status(occupied, int(rows[0]["total_beds"]))

        for row in rows:
            total_beds = int(row["total_beds"])
            delta = 1 if row["event_type"] == "ADMISSION" else -1
            occupied = max(0, min(total_beds, occupied + delta))
            pct, status = self._status(occupied, total_beds)
            if status != last and status in self._thresholds:
                yield Row(
                    alert_ts=row["event_ts"],
                    department=department,
                    alert_type="OCCUPANCY",
                    severity=status,
                    value=float(pct),
                    threshold=float(self._thresholds[status]),
                    message=f"{department} occupancy {pct}% is {status}",
                )
            last = status

        self._state.update((occupied, last))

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


def alerts_stream(events_df, ref_df):
    """Per-event occupancy alerts. Write with outputMode("update").

    Takes the parsed clean events (not occupancy_stream output) plus
    department_ref for starting_occupied, so every ADMISSION/DISCHARGE
    is checked in event_ts order within its micro-batch.
    """
    cfg = load_config()["thresholds"]
    spark = events_df.sparkSession
    # transformWithState needs the RocksDB state store.
    spark.conf.set(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    )
    processor = _OccupancyAlertProcessor(
        warning_pct=cfg["occupancy_warning_pct"],
        critical_pct=cfg["occupancy_critical_pct"],
    )
    events = (
        events_df
        .filter(F.col("event_type").isin("ADMISSION", "DISCHARGE"))
        .filter(F.col("event_ts").isNotNull())
        .join(ref_df.select("department", "starting_occupied"),
              on="department", how="inner")
        .select("event_id", "event_type", "department", "event_ts",
                "total_beds", "starting_occupied")
    )
    return (
        events
        .groupBy("department")
        .transformWithState(
            statefulProcessor=processor,
            outputStructType=ALERT_SCHEMA,
            outputMode="Update",
            timeMode="None",
        )
    )
