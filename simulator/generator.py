r"""
Patient-flow events and the replay (M2).
Each CSV row becomes: an ADMISSION, a DISCHARGE and a WAIT event.
Raw values are kept exactly as in the file, dirt included. Everything is sorted by time.

Used by M1:  from simulator.generator import stream_events
Run alone:   python simulator\generator.py     (writes the 200-row samples for M3)
"""
import argparse
import json
import random
import time
from collections import namedtuple
from pathlib import Path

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

# one event = topic + key + value (a dict)
Event = namedtuple("Event", ["topic", "key", "value"])


def _to_ts(series):
    """Text -> datetime, used for SORTING only. The raw text is never changed."""
    txt = series.str.strip()
    return pd.to_datetime(txt.where(txt != ""), errors="coerce", format="mixed")


def _load(lo):
    df = pd.read_csv(CSV_PATH, dtype=str, keep_default_na=False)
    df["source_row"] = range(1, len(df) + 1)   # 1 = first data row
    adm = _to_ts(df["Admission_Date"])
    dis = _to_ts(df["Discharge_Date"])
    days = pd.to_numeric(df["Length_of_Stay_Days"], errors="coerce")

    # stay repairs (contract 4.1)
    need_fix = adm.notna() & (dis.isna() | (dis < adm))
    good_days = days.between(0, 60)
    fixed = need_fix & good_days
    new_dis = adm + pd.to_timedelta(days, unit="D")
    dis = dis.where(~fixed, new_dis)
    df.loc[fixed, "Discharge_Date"] = new_dis[fixed].dt.strftime("%Y-%m-%d %H:%M:%S.%f")

    # a bad admission date gets no discharge event
    df["send_discharge"] = adm.notna()
    df["t_adm"] = adm.fillna(dis).fillna(lo)
    df["t_dis"] = dis.fillna(adm).fillna(lo)

    # cannot be repaired: leave the whole stay out
    cannot_fix = need_fix & ~good_days
    return df[~cannot_fix].reset_index(drop=True)

def flow_events(df, lo, hi):
    """Return (time, source_row, order, key, value) for ADMISSION and DISCHARGE."""
    out = []
    for r in df.itertuples(index=False):
        pid = r.Patient_ID
        row = int(r.source_row)

        if lo <= r.t_adm < hi:
            value = {
                "event_id": f"{pid}|ADMISSION|{r.Admission_Date}",
                "event_type": "ADMISSION",
                "patient_id": pid,
                "department": r.Department,
                "event_ts": r.Admission_Date,
                "source_row": row,
            }
            out.append((r.t_adm, row, 0, pid, value))

        if r.send_discharge and lo <= r.t_dis < hi:
            value = {
                "event_id": f"{pid}|DISCHARGE|{r.Discharge_Date}",
                "event_type": "DISCHARGE",
                "patient_id": pid,
                "department": r.Department,
                "event_ts": r.Discharge_Date,
                "source_row": row,
            }
            out.append((r.t_dis, row, 2, pid, value))
    return out


def _sort_key(item):
    # item = (time, source_row, order, event)
    return (item[0], item[1], item[2])


def _build(start, end):
    """Return a list of (event_time, Event) sorted by time."""
    lo = pd.Timestamp(start)
    hi = pd.Timestamp(end) + pd.Timedelta(days=1)   # the end day is included
    df = _load(lo)

    items = []
    for t, row, order, key, value in flow_events(df, lo, hi):
        items.append((t, row, order, Event(TOPIC_FLOW, key, value)))
    for t, row, order, key, value in wait_events(df, lo, hi):
        items.append((t, row, order, Event(TOPIC_WAIT, key, value)))

    items.sort(key=_sort_key)

    result = []
    for t, row, order, ev in items:
        result.append((t, ev))
    return result


def build_events(start, end):
    events = []
    for t, ev in _build(start, end):
        events.append(ev)
    return events


def stream_events(start, end, seconds_per_day):
    """Time-ordered events, paced: one day of data takes seconds_per_day seconds.
    Pause = stop calling next(); resume = call next() again (no burst).
    Resume after a restart = call again with start = the last event time."""
    prev_t = None
    prev_real = None
    for t, ev in _build(start, end):
        if prev_t is not None:
            gap = (t - prev_t).total_seconds() / 86400 * seconds_per_day
            wait = gap - (time.monotonic() - prev_real)
            if wait > 0:
                time.sleep(wait)
        prev_t = t
        prev_real = time.monotonic()
        yield ev


# ---------------- sample for M3 ----------------
def _is_dirty(topic, v):
    if v["patient_id"].strip() == "":
        return True
    if v["department"] not in CANONICAL_RAW:
        return True

    if topic == TOPIC_FLOW:
        ts = v["event_ts"]
    else:
        ts = v["seen_ts"]
    if ts.strip() == "":
        return True
    if pd.isna(pd.to_datetime(ts, errors="coerce", format="mixed")):
        return True

    if topic == TOPIC_WAIT:
        w = v["wait_minutes_raw"]
        if not w.isdigit() or int(w) > 1000:
            return True
    return False


def pick_sample(events, topic, n=200, seed=1):
    # 1) only the events of this topic
    ev = []
    for e in events:
        if e.topic == topic:
            ev.append(e)

    # 2) how many times each event_id appears (duplicates)
    id_count = {}
    for e in ev:
        eid = e.value["event_id"]
        id_count[eid] = id_count.get(eid, 0) + 1

    # 3) flag each event: dirty or duplicated
    flags = []
    for e in ev:
        is_bad = _is_dirty(topic, e.value) or id_count[e.value["event_id"]] > 1
        flags.append(is_bad)

    dirty_idx = []
    clean_idx = []
    for i in range(len(ev)):
        if flags[i]:
            dirty_idx.append(i)
        else:
            clean_idx.append(i)

    # 4) pick up to 100 dirty events, plus every other copy of the same event_id
    rng = random.Random(seed)
    picked = rng.sample(dirty_idx, min(100, len(dirty_idx)))
    chosen_ids = set()
    for i in picked:
        chosen_ids.add(ev[i].value["event_id"])

    keep = set()
    for i in range(len(ev)):
        if ev[i].value["event_id"] in chosen_ids:
            keep.add(i)

    # 5) fill the rest with clean events until we reach n
    need = max(0, n - len(keep))
    extra = rng.sample(clean_idx, min(need, len(clean_idx)))
    for i in extra:
        keep.add(i)

    sample = []
    dirty_count = 0
    for i in sorted(keep):
        sample.append(ev[i])
        if flags[i]:
            dirty_count += 1
    return sample, dirty_count


def write_samples(start, end):
    events = build_events(start, end)
    SAMPLES_DIR.mkdir(parents=True, exist_ok=True)
    print(f"events in slice: {len(events)}")

    files = [(TOPIC_FLOW, "raw_patient_flow_sample.jsonl"),
             (TOPIC_WAIT, "raw_wait_times_sample.jsonl")]
    for topic, name in files:
        total = 0
        for e in events:
            if e.topic == topic:
                total += 1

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