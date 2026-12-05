"""Demo script (M2): run the analytics views, print results, chart hourly flow."""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd
import pyodbc
import matplotlib.pyplot as plt

from config.settings import load_config

QUERIES = [
    ("1) Departments at risk (high occupancy)", "SELECT * FROM vw_departments_at_risk"),
    ("2) Beds available now", "SELECT * FROM vw_current_occupancy"),
    ("3) Longest waits, last window", "SELECT TOP 10 * FROM vw_longest_waits_last_window"),
    ("4) Busiest hours", "SELECT TOP 10 * FROM vw_busiest_hours"),
]


def connect():
    s = load_config()["sqlserver"]
    server = os.environ.get("HOSPITAL_DB_SERVER", f"{s['host']},{s['port']}")
    driver = sorted(d for d in pyodbc.drivers() if d.startswith("ODBC Driver"))[-1]
    text = (f"DRIVER={{{driver}}};SERVER={server};DATABASE={s['database']};"
            f"UID={s['user']};PWD={os.environ[s['password_env']]};"
            "Encrypt=yes;TrustServerCertificate=yes")
    return pyodbc.connect(text)


def get_table(conn, sql):
    cur = conn.execute(sql)
    columns = [c[0] for c in cur.description]
    rows = [tuple(r) for r in cur.fetchall()]
    return pd.DataFrame(rows, columns=columns)


def main():
    conn = connect()

    for title, sql in QUERIES:
        print("\n" + title)
        try:
            print(get_table(conn, sql).to_string(index=False))
        except pyodbc.Error as e:
            print("  could not run:", str(e)[:120])

    try:
        flow = get_table(conn, "SELECT hour_of_day, admissions, discharges FROM flow_by_hour")
    except pyodbc.Error as e:
        print("\nchart skipped:", str(e)[:120])
        return
    if flow.empty:
        print("\nchart skipped: flow_by_hour is empty")
        return

    hourly = flow.groupby("hour_of_day")[["admissions", "discharges"]].sum()
    hourly.plot(kind="bar", figsize=(10, 5), title="Hourly flow (all departments)")
    plt.xlabel("hour of day (UTC)")
    plt.ylabel("events")
    plt.tight_layout()
    plt.show()


if __name__ == "__main__":
    main()