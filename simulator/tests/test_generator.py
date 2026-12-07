"""Event conversion tests (M2). Run: python -m pytest simulator\tests -q"""
import pandas as pd
import pytest

from simulator.generator import CSV_PATH, TOPIC_WAIT, _build, _to_ts


@pytest.fixture(scope="module")
def raw():
    return pd.read_csv(CSV_PATH, dtype=str, keep_default_na=False)


@pytest.fixture(scope="module")
def items():
    return _build("2000-01-01", "2100-01-01")     # the whole file


@pytest.fixture(scope="module")
def events(items):
    return [ev for t, ev in items]


def kind_of(event):
    return event.value.get("event_type", "WAIT")


def test_events_per_stay(raw, events):
    kinds = {}
    for e in events:
        kinds.setdefault(e.value["source_row"], []).append(kind_of(e))
    assert len(kinds) == len(raw)

    adm = _to_ts(raw["Admission_Date"])
    for row, found in kinds.items():
        if pd.isna(adm[row - 1]):          # bad admission date: no discharge
            assert sorted(found) == ["ADMISSION", "WAIT"]
        else:
            assert sorted(found) == ["ADMISSION", "DISCHARGE", "WAIT"]


def test_ids_unique_per_event_type(events):
    ids = {"ADMISSION": set(), "DISCHARGE": set(), "WAIT": set()}
    for e in events:
        assert f"|{kind_of(e)}|" in e.value["event_id"]
        ids[kind_of(e)].add(e.value["event_id"])
    assert not ids["ADMISSION"] & ids["DISCHARGE"]
    assert not ids["ADMISSION"] & ids["WAIT"]
    assert not ids["DISCHARGE"] & ids["WAIT"]


def test_duplicate_rows_share_an_id(raw, events):
    id_of = {}
    for e in events:
        id_of[(e.value["source_row"], kind_of(e))] = e.value["event_id"]

    dups = raw[raw.duplicated(keep=False)]
    assert len(dups) > 0
    for rows in dups.groupby(list(raw.columns)).groups.values():
        for kind in ["ADMISSION", "DISCHARGE", "WAIT"]:
            ids = {id_of.get((i + 1, kind)) for i in rows}
            assert len(ids) == 1


def test_events_are_in_time_order(items):
    times = [t for t, ev in items]
    assert times == sorted(times)


def test_raw_values_are_untouched(raw, events):
    rows = raw.to_dict("records")
    for e in events:
        v = e.value
        r = rows[v["source_row"] - 1]
        assert v["patient_id"] == r["Patient_ID"]
        assert v["department"] == r["Department"]
        if e.topic == TOPIC_WAIT:
            assert v["seen_ts"] == r["Admission_Date"]
            assert v["wait_minutes_raw"] == r["Wait_Time_Minutes"]
        elif v["event_type"] == "ADMISSION":
            assert v["event_ts"] == r["Admission_Date"]
        elif v["event_ts"] != r["Discharge_Date"]:
            # the only allowed change: a repaired discharge (contract 4.1)
            old = pd.to_datetime(r["Discharge_Date"].strip() or None, errors="coerce", format="mixed")
            adm = pd.to_datetime(r["Admission_Date"], errors="coerce", format="mixed")
            assert pd.isna(old) or old < adm