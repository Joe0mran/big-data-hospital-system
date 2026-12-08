##Owner: M4

import json
import os
import sys
from datetime import datetime

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from spark.common import PATIENT_FLOW_SCHEMA
from spark.job_a_occupancy import alerts_stream, occupancy_stream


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


# --- Alerts -------------------------------------------------------------------
# alerts_stream is stateful, so these tests run a real stream: each file written
# to the source folder is processed as one micro-batch.
class AlertStream:
    def __init__(self, source_df, folder, name):
        self.spark = source_df.sparkSession
        self.folder = folder
        self.batches = 0
        self.seen = 0
        self.name = name
        self.query = (
            alerts_stream(source_df)
            .writeStream
            .format("memory")
            .queryName(name)
            .outputMode("update")
            .option("checkpointLocation", str(folder.parent / f"checkpoint_{name}"))
            .start()
        )

    def send(self, rows):
        """Process one micro-batch and return only the alerts it produced."""
        self.batches += 1
        path = self.folder / f"batch_{self.batches}.json"
        path.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
        self.query.processAllAvailable()
        alerts = self.spark.table(self.name).orderBy("alert_ts").collect()
        new, self.seen = alerts[self.seen:], len(alerts)
        return new


def occupancy_row(pct, status, minute):
    return {
        "department": "ICU",
        "occupancy_pct": pct,
        "status": status,
        "updated_at": f"2026-12-04T10:{minute:02d}:00Z",
    }


@pytest.fixture
def alerts(spark, tmp_path, request):
    folder = tmp_path / "occupancy"
    folder.mkdir()
    source = spark.readStream.schema(
        "department string, occupancy_pct double, status string, updated_at timestamp"
    ).json(str(folder))
    stream = AlertStream(source, folder, request.node.name)
    yield stream
    stream.query.stop()


def test_no_alert_while_ok(alerts):
    assert alerts.send([occupancy_row(50.0, "OK", 1)]) == []
    assert alerts.send([occupancy_row(84.0, "OK", 2)]) == []


def test_one_alert_when_crossing_into_warning(alerts):
    assert alerts.send([occupancy_row(80.0, "OK", 1)]) == []
    new = alerts.send([occupancy_row(85.0, "WARNING", 2)])

    assert len(new) == 1
    assert new[0].asDict() == {
        "alert_ts": datetime.fromisoformat("2026-12-04T10:02:00+00:00")
        .astimezone().replace(tzinfo=None),
        "department": "ICU",
        "alert_type": "OCCUPANCY",
        "severity": "WARNING",
        "value": 85.0,
        "threshold": 85.0,
        "message": "ICU occupancy 85.0% is WARNING",
    }


def test_one_alert_when_crossing_into_critical(alerts):
    alerts.send([occupancy_row(90.0, "WARNING", 1)])
    new = alerts.send([occupancy_row(95.0, "CRITICAL", 2)])

    assert [(a.severity, a.value, a.threshold) for a in new] == [("CRITICAL", 95.0, 95.0)]


def test_no_alert_when_status_stays_the_same(alerts):
    assert len(alerts.send([occupancy_row(86.0, "WARNING", 1)])) == 1
    assert alerts.send([occupancy_row(90.0, "WARNING", 2)]) == []
    assert len(alerts.send([occupancy_row(96.0, "CRITICAL", 3)])) == 1
    assert alerts.send([occupancy_row(99.0, "CRITICAL", 4)]) == []


def test_alerts_work_on_occupancy_stream_output(spark, tmp_path):
    folder = tmp_path / "events"
    folder.mkdir()
    reference = spark.createDataFrame(
        [("ICU", 20, 16)], ["department", "total_beds", "starting_occupied"]
    )
    events = spark.readStream.schema(PATIENT_FLOW_SCHEMA).json(str(folder))
    stream = AlertStream(occupancy_stream(events, reference), folder, "chained")

    def admission(event_id):
        values = make_event(event_id, "ADMISSION", event_id, "ICU", 20)
        return dict(zip(PATIENT_FLOW_SCHEMA.fieldNames(), values))

    try:
        first = stream.send([admission("e1")])   # 17/20 = 85%
        second = stream.send([admission("e2")])  # 18/20 = 90%
    finally:
        stream.query.stop()

    assert [a.severity for a in first] == ["WARNING"]
    assert second == []


def test_many_departments_in_one_batch(spark, tmp_path):
    # With a reference table built from pandas, several departments per
    # partition used to crash the alerts query.
    folder = tmp_path / "events"
    folder.mkdir()
    departments = [
        "EMERGENCY", "ICU", "CARDIOLOGY", "NEUROLOGY", "ONCOLOGY",
        "ORTHOPEDICS", "GENERAL_SURGERY", "GYNECOLOGY", "PEDIATRICS",
        "DERMATOLOGY",
    ]
    reference = spark.createDataFrame(pd.DataFrame(
        [(d, 20, 16) for d in departments],
        columns=["department", "total_beds", "starting_occupied"],
    ))
    previous = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    try:
        events = spark.readStream.schema(PATIENT_FLOW_SCHEMA).json(str(folder))
        (folder / "batch.json").write_text("\n".join(
            json.dumps(dict(zip(PATIENT_FLOW_SCHEMA.fieldNames(),
                                make_event(d, "ADMISSION", d, d, 20))))
            for d in departments
        ), encoding="utf-8")
        new = []
        # foreachBatch, as run_job_a uses.
        query = (
            alerts_stream(occupancy_stream(events, reference))
            .writeStream
            .outputMode("update")
            .foreachBatch(lambda df, _: new.extend(df.collect()))
            .option("checkpointLocation", str(tmp_path / "checkpoint"))
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", previous)

    assert sorted(a.department for a in new) == sorted(departments)
