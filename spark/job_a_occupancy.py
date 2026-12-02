"""
Spark job A: running bed occupancy, availability, status, occupancy alerts.
Owner: M4

TODO (Day 1: 7 h, Day 2: 6 h):
- ADMISSION +1, DISCHARGE -1, TRANSFER -1 source and +1 destination (explode into two rows).
- Group by department, sum, add starting_occupied from department_ref (update mode).
- available = total_beds - occupied; occupancy_pct; clamp 0..total_beds; status OK / WARNING / CRITICAL.
- Alerts only when a department moves into WARNING or CRITICAL.
Expose functions that return DataFrames so M6's run_job_a.py can write them:
"""

def occupancy_stream(events_df, ref_df):
    raise NotImplementedError


def alerts_stream(occupancy_df):
    raise NotImplementedError
