##Owner: M4

import os
import sys

import pytest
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

@pytest.fixture(scope="module")
def spark():
    # Make Spark workers use the same Python as pytest.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("job-a-unit-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def make_event(event_id, event_type, patient_id, department, total_beds):
    return (
        event_id,
        event_type,
        patient_id,
        department,
        "2026-12-04T10:00:00Z",
        total_beds,
        "2026-12-04T10:00:01Z",
    )


def calculate(spark, events, reference):
    events_df = spark.createDataFrame(events, PATIENT_FLOW_SCHEMA)
    ref_df = spark.createDataFrame(
        reference,
        ["department", "total_beds", "starting_occupied"],
    )
    return {
        row["department"]: row.asDict()
        for row in occupancy_stream(events_df, ref_df).collect()
    }


def test_starting_occupancy_plus_one_admission_and_discharge(spark):
    result = calculate(
        spark,
        [
            make_event("e1", "ADMISSION", "p1", "ICU", 10),
            make_event("e2", "DISCHARGE", "p2", "ICU", 10),
        ],
        [("ICU", 10, 4)],
    )["ICU"]

    assert result["occupied"] == 4
    assert result["available"] == 6
    assert result["occupancy_pct"] == 40.0
    assert result["status"] == "OK"


def test_clamps_at_zero_and_capacity(spark):
    result = calculate(
        spark,
        [
            make_event("e1", "DISCHARGE", "p1", "EMERGENCY", 10),
            make_event("e2", "ADMISSION", "p2", "CARDIOLOGY", 10),
        ],
        [
            ("EMERGENCY", 10, 0),
            ("CARDIOLOGY", 10, 10),
        ],
    )

    assert result["EMERGENCY"]["occupied"] == 0
    assert result["EMERGENCY"]["clamp_count"] == 1

    assert result["CARDIOLOGY"]["occupied"] == 10
    assert result["CARDIOLOGY"]["available"] == 0
    assert result["CARDIOLOGY"]["clamp_count"] == 1


def test_status_thresholds(spark):
    result = calculate(
        spark,
        [
            make_event("e1", "ADMISSION", "p1", "PEDIATRICS", 25),
            make_event("e2", "ADMISSION", "p2", "NEUROLOGY", 20),
            make_event("e3", "ADMISSION", "p3", "ONCOLOGY", 20),
        ],
        [
            ("PEDIATRICS", 25, 20),  # 21/25 = 84%
            ("NEUROLOGY", 20, 16),   # 17/20 = 85%
            ("ONCOLOGY", 20, 18),    # 19/20 = 95%
        ],
    )

    assert result["PEDIATRICS"]["status"] == "OK"
    assert result["PEDIATRICS"]["occupancy_pct"] == 84.0

    assert result["NEUROLOGY"]["status"] == "WARNING"
    assert result["NEUROLOGY"]["occupancy_pct"] == 85.0

    assert result["ONCOLOGY"]["status"] == "CRITICAL"
    assert result["ONCOLOGY"]["occupancy_pct"] == 95.0