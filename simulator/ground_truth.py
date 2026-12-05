"""Ground truth (M2): the answer key for the SQL Server results."""
import pandas as pd

from simulator.generator import build_events, TOPIC_FLOW, ROOT


def load_lookup():
    v = pd.read_csv(ROOT / "docs" / "department_variants.csv",
                    dtype=str, keep_default_na=False)
    v = v[v["action"] == "MAP"]
    return dict(zip(v["raw_department"], v["department"]))


def to_time(text):
    text = text.strip()
    if text == "":
        return pd.NaT
    return pd.to_datetime(text, errors="coerce", format="mixed")


def clean_events(start, end):
    lookup = load_lookup()
    flow = []
    waits = []
    dropped = []      # (reason, topic); DUPLICATE is only for our own counting
    seen = set()

    for e in build_events(start, end):
        v = e.value

        if v["event_id"] in seen:
            dropped.append(("DUPLICATE", e.topic))
            continue
        seen.add(v["event_id"])

        if v["patient_id"].strip() == "":
            dropped.append(("MISSING_FIELD", e.topic))
            continue

        dept = lookup.get(v["department"])
        if dept is None:
            dropped.append(("UNKNOWN_DEPARTMENT", e.topic))
            continue

        if e.topic == TOPIC_FLOW:
            ts = to_time(v["event_ts"])
            if pd.isna(ts):
                dropped.append(("BAD_TIMESTAMP", e.topic))
                continue
            flow.append({"event_id": v["event_id"],
                         "event_type": v["event_type"],
                         "department": dept,
                         "event_ts": ts})
        else:
            ts = to_time(v["seen_ts"])
            if pd.isna(ts):
                dropped.append(("BAD_TIMESTAMP", e.topic))
                continue
            w = v["wait_minutes_raw"].lower().replace("min", "").strip()
            if not w.lstrip("-").isdigit() or not 0 <= int(w) <= 1000:
                dropped.append(("BAD_WAIT", e.topic))
                continue
            waits.append({"event_id": v["event_id"],
                          "department": dept,
                          "seen_ts": ts,
                          "wait_minutes": int(w)})

    flow = pd.DataFrame(flow).sort_values("event_ts", kind="stable")
    waits = pd.DataFrame(waits)
    return flow, waits, dropped


def load_reference():
    return pd.read_csv(ROOT / "data" / "department_ref.csv")


def status_of(pct):
    if pct >= 95:
        return "CRITICAL"
    if pct >= 85:
        return "WARNING"
    return "OK"


def occupancy_tables(flow, ref):
    history = []
    current = []

    for r in ref.itertuples(index=False):
        occupied = r.starting_occupied
        clamps = 0
        last_ts = flow["event_ts"].min()

        rows = flow[flow["department"] == r.department]
        for e in rows.itertuples(index=False):
            if e.event_type == "ADMISSION":
                occupied += 1
            else:
                occupied -= 1
            if occupied < 0:
                occupied = 0
                clamps += 1
            if occupied > r.total_beds:
                occupied = r.total_beds
                clamps += 1
            last_ts = e.event_ts
            history.append({"department": r.department, "event_ts": e.event_ts,
                            "occupied": occupied})

        pct = round(occupied / r.total_beds * 100, 2)
        current.append({"department": r.department,
                        "occupied": occupied,
                        "total_beds": r.total_beds,
                        "available": r.total_beds - occupied,
                        "occupancy_pct": pct,
                        "status": status_of(pct),
                        "clamp_count": clamps,
                        "updated_at": last_ts})

    return pd.DataFrame(history), pd.DataFrame(current)


def wait_stats_table(waits):
    parts = []
    for k in range(4):
        w = waits.copy()
        w["window_start"] = w["seen_ts"].dt.floor("6h") - pd.Timedelta(hours=6 * k)
        parts.append(w)
    all_w = pd.concat(parts)

    stats = all_w.groupby(["window_start", "department"])["wait_minutes"].agg(
        avg_wait_min="mean",
        max_wait_min="max",
        p90_wait_min=lambda s: s.quantile(0.9),
        patients="count").reset_index()

    stats["avg_wait_min"] = stats["avg_wait_min"].round(2)
    stats["window_end"] = stats["window_start"] + pd.Timedelta(days=1)
    return stats[["window_start", "window_end", "department", "avg_wait_min",
                  "max_wait_min", "p90_wait_min", "patients"]]


def flow_by_hour_table(flow):
    f = flow.copy()
    f["day_of_week"] = (f["event_ts"].dt.dayofweek + 1) % 7 + 1   # 1 = Sunday
    f["hour_of_day"] = f["event_ts"].dt.hour
    f["admissions"] = (f["event_type"] == "ADMISSION").astype(int)
    f["discharges"] = (f["event_type"] == "DISCHARGE").astype(int)
    return f.groupby(["day_of_week", "hour_of_day", "department"])[
        ["admissions", "discharges"]].sum().reset_index()


def alerts_table(history, ref, ws):
    rows = []
    beds = dict(zip(ref["department"], ref["total_beds"]))

    for dept in ref["department"]:
        last = "OK"
        h = history[history["department"] == dept]
        for e in h.itertuples(index=False):
            pct = round(e.occupied / beds[dept] * 100, 2)
            now = status_of(pct)
            if now != last and now != "OK":
                limit = 95 if now == "CRITICAL" else 85
                rows.append({"alert_ts": e.event_ts, "department": dept,
                             "alert_type": "OCCUPANCY", "severity": now,
                             "value": pct, "threshold": limit,
                             "message": f"{dept} occupancy {pct}% is {now}"})
            last = now

    for w in ws[ws["avg_wait_min"] > 180].itertuples(index=False):
        rows.append({"alert_ts": w.window_end, "department": w.department,
                     "alert_type": "LONG_WAIT", "severity": "WARNING",
                     "value": w.avg_wait_min, "threshold": 180,
                     "message": f"{w.department} average wait {w.avg_wait_min} min"})

    columns = ["alert_ts", "department", "alert_type", "severity",
               "value", "threshold", "message"]
    return pd.DataFrame(rows, columns=columns)


def ground_truth(start="2026-04-26", end="2026-06-25"):
    flow, waits, dropped = clean_events(start, end)
    ref = load_reference()
    history, current = occupancy_tables(flow, ref)
    ws = wait_stats_table(waits)
    return {"department_ref": ref,
            "bed_occupancy_current": current,
            "wait_stats": ws,
            "flow_by_hour": flow_by_hour_table(flow),
            "alerts": alerts_table(history, ref, ws),
            "occupancy_history": history}