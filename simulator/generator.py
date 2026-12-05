r"""
Patient-flow events and the replay (M2).
Each CSV row becomes: an ADMISSION, a DISCHARGE (a 'Transferred' outcome is just a
discharge) and a WAIT event (built in wait_generator.py). Raw values are kept
exactly as in the file, dirt included. Everything is sorted by time.

Used by M1:  from simulator.generator import stream_events
Run alone:   python simulator\generator.py     (writes the 200-row samples for M3)
"""
import argparse
import json
import random
import time
from collections import Counter
from pathlib import Path
from typing import Iterator, NamedTuple

import pandas as pd

try:
    from simulator.wait_generator import TOPIC_WAIT, wait_events
except ImportError:
    from wait_generator import TOPIC_WAIT, wait_events

ROOT = Path(__file__).resolve().parent.parent
CSV_PATH = ROOT / "data" / "raw" / "Hospital_Operations_Dataset_Dirty.csv"
SAMPLES_DIR = ROOT / "data" / "samples"

TOPIC_FLOW = "hospital.raw.patient_flow"

CANONICAL_RAW = {"Emergency", "ICU", "Cardiology", "Neurology", "Oncology",
                 "Orthopedics", "General Surgery", "Gynecology", "Pediatrics",
                 "Dermatology"}


class Event(NamedTuple):
    topic: str
    key: str
    value: dict


def _to_ts(series):
    """Parse text to datetime for SORTING only. The raw text is never changed."""
    txt = series.str.strip()
    return pd.to_datetime(txt.where(txt != ""), errors="coerce", format="mixed")


def _load(lo):
    df = pd.read_csv(CSV_PATH, dtype=str, keep_default_na=False)
    df["source_row"] = range(1, len(df) + 1)   # 1 = first data row
    adm = _to_ts(df["Admission_Date"])
    dis = _to_ts(df["Discharge_Date"])
    # time used only for ordering: own time, else the other date of the same row
    df["t_adm"] = adm.fillna(dis).fillna(lo)
    df["t_dis"] = dis.fillna(adm).fillna(lo)
    return df


def flow_events(df, lo, hi):
    """Return (time, source_row, order, key, value) for ADMISSION and DISCHARGE."""
    out = []
    for r in df.itertuples(index=False):
        pid = r.Patient_ID
        row = int(r.source_row)
        if lo <= r.t_adm < hi:
            out.append((r.t_adm, row, 0, pid, {
                "event_id": f"{pid}|ADMISSION|{r.Admission_Date}",
                "event_type": "ADMISSION",
                "patient_id": pid,
                "department": r.Department,
                "event_ts": r.Admission_Date,
                "source_row": row,
            }))
        if lo <= r.t_dis < hi:
            out.append((r.t_dis, row, 2, pid, {
                "event_id": f"{pid}|DISCHARGE|{r.Discharge_Date}",
                "event_type": "DISCHARGE",
                "patient_id": pid,
                "department": r.Department,
                "event_ts": r.Discharge_Date,
                "source_row": row,
            }))
    return out


def _build(start, end):
    """Return a list of (event_time, Event) sorted by time."""
    lo = pd.Timestamp(start)
    hi = pd.Timestamp(end) + pd.Timedelta(days=1)   # end day is included
    df = _load(lo)
    items = [(t, row, o, Event(TOPIC_FLOW, k, v))
             for t, row, o, k, v in flow_events(df, lo, hi)]
    items += [(t, row, o, Event(TOPIC_WAIT, k, v))
              for t, row, o, k, v in wait_events(df, lo, hi)]
    items.sort(key=lambda x: (x[0], x[1], x[2]))
    return [(t, ev) for t, _, _, ev in items]


def build_events(start: str, end: str) -> list:
    return [ev for _, ev in _build(start, end)]


def stream_events(start: str, end: str, seconds_per_day: float) -> Iterator[Event]:
    """Time-ordered events, paced: one day of data takes seconds_per_day seconds."""
    lo = pd.Timestamp(start)
    begin = time.monotonic()
    for t, ev in _build(start, end):
        due = (t - lo).total_seconds() / 86400 * seconds_per_day
        wait = due - (time.monotonic() - begin)
        if wait > 0:
            time.sleep(wait)
        yield ev


# ---------------- sample for M3 ----------------
def _is_dirty(topic, v):
    if v["patient_id"].strip() == "":
        return True
    if v["department"] not in CANONICAL_RAW:
        return True
    ts = v["event_ts"] if topic == TOPIC_FLOW else v["seen_ts"]
    if ts.strip() == "" or pd.isna(pd.to_datetime(ts, errors="coerce", format="mixed")):
        return True
    if topic == TOPIC_WAIT:
        w = v["wait_minutes_raw"]
        if not w.isdigit() or int(w) > 1000:
            return True
    return False


def pick_sample(events, topic, n=200, seed=1):
    ev = [e for e in events if e.topic == topic]
    ids = Counter(e.value["event_id"] for e in ev)
    flags = [_is_dirty(topic, e.value) or ids[e.value["event_id"]] > 1 for e in ev]
    dirty_idx = [i for i, f in enumerate(flags) if f]
    clean_idx = [i for i, f in enumerate(flags) if not f]

    rng = random.Random(seed)
    picked = rng.sample(dirty_idx, min(100, len(dirty_idx)))
    chosen_ids = {ev[i].value["event_id"] for i in picked}
    keep = {i for i, e in enumerate(ev) if e.value["event_id"] in chosen_ids}
    need = max(0, n - len(keep))
    keep |= set(rng.sample(clean_idx, min(need, len(clean_idx))))
    return [ev[i] for i in sorted(keep)], sum(flags[i] for i in keep)


def write_samples(start, end):
    events = build_events(start, end)
    SAMPLES_DIR.mkdir(parents=True, exist_ok=True)
    print(f"events in slice: {len(events)}")
    for topic, name in [(TOPIC_FLOW, "raw_patient_flow_sample.jsonl"),
                        (TOPIC_WAIT, "raw_wait_times_sample.jsonl")]:
        total = sum(1 for e in events if e.topic == topic)
        sample, dirty = pick_sample(events, topic)
        path = SAMPLES_DIR / name
        with open(path, "w", encoding="utf-8") as f:
            for e in sample:
                f.write(json.dumps(e.value, ensure_ascii=False) + "\n")
        print(f"{topic}: {total} events in slice -> {len(sample)} in sample "
              f"({dirty} dirty) -> {path}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2026-04-26")
    ap.add_argument("--end", default="2026-06-25")
    args = ap.parse_args()
    write_samples(args.start, args.end)