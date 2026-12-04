"""
Wait-time events (M2).
One raw WAIT event per CSV row: seen_ts is the admission time, and the raw wait
value is carried as-is. Nothing is cleaned here; cleaning is NiFi's job.
Called by generator.py (stream_events).
"""

TOPIC_WAIT = "hospital.raw.wait_times"


def wait_events(df, lo, hi):
    """Return (time, source_row, order, key, value) for rows admitted in [lo, hi)."""
    out = []
    for r in df.itertuples(index=False):
        if lo <= r.t_adm < hi:
            pid = r.Patient_ID
            out.append((r.t_adm, int(r.source_row), 1, pid, {
                "event_id": f"{pid}|WAIT|{r.Admission_Date}",
                "patient_id": pid,
                "department": r.Department,
                "seen_ts": r.Admission_Date,
                "wait_minutes_raw": r.Wait_Time_Minutes,
                "source_row": int(r.source_row),
            }))
    return out