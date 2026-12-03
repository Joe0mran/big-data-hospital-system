"""
Unit tests for job A.
Owner: M4

TODO (Day 2, 3 h): static DataFrame: one admission, one discharge, one transfer, clamping at 0 and at capacity, status thresholds.
"""

from pyspark.sql import SparkSession

from spark.common import PATIENT_FLOW_SCHEMA
from spark.job_a_occupancy import occupancy_stream


def test_three_events_give_expected_occupancy():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("occupancy-static-test")
        .getOrCreate()
    )

    try:
        events = spark.createDataFrame(
            [
                ("e1", "ADMISSION", "p1", "ICU", "2026-12-03T10:00:00Z", 10, "2026-12-03T10:00:01Z"),
                ("e2", "ADMISSION", "p2", "ICU", "2026-12-03T10:05:00Z", 10, "2026-12-03T10:05:01Z"),
                ("e3", "DISCHARGE", "p1", "ICU", "2026-12-03T10:10:00Z", 10, "2026-12-03T10:10:01Z"),
            ],
            schema=PATIENT_FLOW_SCHEMA,
        )

        reference = spark.createDataFrame(
            [("ICU", 10, 4)],
            ["department", "total_beds", "starting_occupied"],
        )

        result = occupancy_stream(events, reference).collect()

        assert len(result) == 1
        assert result[0]["department"] == "ICU"
        assert result[0]["occupied"] == 5
    finally:
        spark.stop()