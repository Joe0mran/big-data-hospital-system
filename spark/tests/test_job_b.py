import json

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark import run_job_b
from spark.job_b_patterns import (
    PATIENT_FLOW_SCHEMA,
    flow_by_hour_stream,
    parse_patient_flow,
)
from spark.job_b_waits import (
    WAIT_TIMES_SCHEMA,
    parse_wait_times,
    wait_alerts_stream,
    wait_stats_stream,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("job-b-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def read_jsonl(spark, tmp_path, name, rows, schema=None):
    """Write rows as JSON lines to a temp file, read them back."""
    path = tmp_path / name
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    reader = spark.read.schema(schema) if schema else spark.read
    return reader.json(str(path))


# --- Test data: waits --------------------------------------------------------
# EMERGENCY waits 60,90,...,300 -> avg 168.75, max 300, p90 300
# ICU waits 10..60              -> avg 35, max 60, p90 60
def wait_rows():
    rows = []
    emergency = [60, 90, 120, 150, 180, 210, 240, 300]
    for i, wait in enumerate(emergency, start=1):
        rows.append({
            "event_id": f"w-{i}", "patient_id": f"P{i}",
            "department": "EMERGENCY",
            "arrival_ts": "2026-04-26T00:00:00Z",
            "seen_ts": f"2026-04-26T0{i}:00:00Z",
            "wait_minutes": wait, "processed_ts": "2026-04-26T06:00:00Z",
        })
    for i, wait in enumerate([10, 20, 30, 40, 50, 60], start=1):
        rows.append({
            "event_id": f"w-icu-{i}", "patient_id": f"Q{i}",
            "department": "ICU",
            "arrival_ts": "2026-04-26T00:00:00Z",
            "seen_ts": f"2026-04-26T0{i}:15:00Z",
            "wait_minutes": wait, "processed_ts": "2026-04-26T06:00:00Z",
        })
    return rows


def fullest_window(stats_rows, department):
    """Sliding windows repeat patients; take the window with most."""
    mine = [r for r in stats_rows if r.department == department]
    return max(mine, key=lambda r: r.patients)


def test_wait_statistics(spark, tmp_path):
    raw = read_jsonl(spark, tmp_path, "waits.jsonl", wait_rows(), WAIT_TIMES_SCHEMA)
    waits = parse_wait_times(raw)
    assert waits.count() == 14

    stats = wait_stats_stream(waits).collect()
    em = fullest_window(stats, "EMERGENCY")
    assert em.avg_wait_min == 168.75
    assert em.max_wait_min == 300
    assert em.p90_wait_min == 300
    assert em.patients == 8

    icu = fullest_window(stats, "ICU")
    assert icu.avg_wait_min == 35.0
    assert icu.max_wait_min == 60
    assert icu.p90_wait_min == 60
    assert icu.patients == 6


def test_alert_breach_and_non_breach(spark, tmp_path):
    # Two fake windows: EMERGENCY average 200 (breach, limit 180),
    # ICU average 35 (no breach). Exactly one alert must come out.
    rows = [
        {"window_start": "2026-04-26T00:00:00Z",
         "window_end": "2026-04-27T00:00:00Z", "department": "EMERGENCY",
         "avg_wait_min": 200.0, "max_wait_min": 300,
         "p90_wait_min": 290, "patients": 10},
        {"window_start": "2026-04-26T00:00:00Z",
         "window_end": "2026-04-27T00:00:00Z", "department": "ICU",
         "avg_wait_min": 35.0, "max_wait_min": 60,
         "p90_wait_min": 55, "patients": 6},
    ]
    stats = read_jsonl(spark, tmp_path, "stats.jsonl", rows).withColumn(
        "window_start", F.try_to_timestamp(F.col("window_start"))
    ).withColumn("window_end", F.try_to_timestamp(F.col("window_end")))

    alerts = [a for a in wait_alerts_stream(stats).collect()
              if a.severity == "WARNING"]
    assert len(alerts) == 1
    assert alerts[0].department == "EMERGENCY"
    assert alerts[0].alert_type == "LONG_WAIT"
    assert alerts[0].severity == "WARNING"
    assert alerts[0].value == 200.0
    assert alerts[0].threshold == 180


# --- Test data: patient flow -------------------------------------------------
# 2026-04-26 is a Sunday (day_of_week 1), 2026-04-27 is Monday (2).
# Hand counts:
#   Sun 01:00 EMERGENCY  admissions 2, discharges 1
#   Sun 02:00 EMERGENCY  admissions 1, discharges 0
#   Sun 01:00 ICU        admissions 1, discharges 1
#   Mon 01:00 EMERGENCY  admissions 1, discharges 2
#   Mon 23:00 ICU        admissions 0, discharges 2
#   Sun 23:00 CARDIOLOGY admissions 1, discharges 0
def flow_rows():
    def row(n, kind, dept, ts):
        return {"event_id": f"f-{n}", "event_type": kind,
                "patient_id": f"P{n}", "department": dept,
                "event_ts": ts, "total_beds": 100,
                "processed_ts": "2026-04-28T00:00:00Z"}
    return [
        row(1, "ADMISSION", "EMERGENCY", "2026-04-26T01:10:00Z"),
        row(2, "ADMISSION", "EMERGENCY", "2026-04-26T01:40:00Z"),
        row(3, "DISCHARGE", "EMERGENCY", "2026-04-26T01:55:00Z"),
        row(4, "ADMISSION", "EMERGENCY", "2026-04-26T02:05:00Z"),
        row(5, "ADMISSION", "ICU", "2026-04-26T01:15:00Z"),
        row(6, "DISCHARGE", "ICU", "2026-04-26T01:45:00Z"),
        row(7, "ADMISSION", "EMERGENCY", "2026-04-27T01:20:00Z"),
        row(8, "DISCHARGE", "EMERGENCY", "2026-04-27T01:30:00Z"),
        row(9, "DISCHARGE", "EMERGENCY", "2026-04-27T01:50:00Z"),
        row(10, "DISCHARGE", "ICU", "2026-04-27T23:10:00Z"),
        row(11, "DISCHARGE", "ICU", "2026-04-27T23:40:00Z"),
        row(12, "ADMISSION", "CARDIOLOGY", "2026-04-26T23:30:00Z"),
    ]


def test_flow_by_hour_counts(spark, tmp_path):
    raw = read_jsonl(spark, tmp_path, "flow.jsonl", flow_rows(), PATIENT_FLOW_SCHEMA)
    counts = flow_by_hour_stream(parse_patient_flow(raw)).collect()
    got = {(r.day_of_week, r.hour_of_day, r.department):
           (r.admissions, r.discharges) for r in counts}
    assert got == {
        (1, 1, "EMERGENCY"): (2, 1),
        (1, 2, "EMERGENCY"): (1, 0),
        (1, 1, "ICU"): (1, 1),
        (2, 1, "EMERGENCY"): (1, 2),
        (2, 23, "ICU"): (0, 2),
        (1, 23, "CARDIOLOGY"): (1, 0),
    }


def test_wait_alerts_final_window_and_false_alert_removed(
        spark, tmp_path, monkeypatch):
    # Update mode + reconciliation: ICU starts at 300 (partial false
    # breach) then falls to 155, so its alert must be deleted.
    # EMERGENCY breaches in a window that never closes (end of
    # replay) and must still alert. Append mode missed those.
    table = {}

    def fake_upsert(df, table_name, keys):
        for r in df.collect():
            table[(str(r.alert_ts), r.department)] = r.value

    def fake_delete(df, table_name, keys):
        for r in df.collect():
            table.pop((str(r.alert_ts), r.department), None)

    monkeypatch.setattr(run_job_b, "write_upsert", fake_upsert)
    monkeypatch.setattr(run_job_b, "delete_rows", fake_delete)
    folder = tmp_path / "waits"
    folder.mkdir()
    waits = parse_wait_times(
        spark.readStream.schema(WAIT_TIMES_SCHEMA).json(str(folder))
    )
    query = run_job_b.start_query(
        wait_alerts_stream(wait_stats_stream(waits)),
        run_job_b.QUERY_WAIT_ALERTS, "alerts",
        ["alert_ts", "department", "alert_type"],
        {"checkpoint_dir": str(tmp_path / "checkpoints"), "trigger_seconds": 1},
    )

    def send(number, hour, department, wait):
        ts = f"2026-04-26T{hour:02d}:00:00Z"
        (folder / f"{number}.json").write_text(json.dumps({
            "event_id": f"e{number}", "patient_id": f"P{number}",
            "department": department, "arrival_ts": ts, "seen_ts": ts,
            "wait_minutes": wait, "processed_ts": ts,
        }), encoding="utf-8")
        query.processAllAvailable()

    try:
        send(1, 1, "ICU", 300)
        send(2, 1, "EMERGENCY", 300)
        send(3, 2, "ICU", 10)
    finally:
        query.stop()

    assert table
    assert {dept for _, dept in table} == {"EMERGENCY"}
