"""
Spark job B: windowed wait statistics and long-wait alerts.
Owner: M5

TODO (Day 1, 11 h):
- Parse clean wait_times, cast timestamps, watermark 10 minutes on seen_ts.
- 15-minute window sliding every 5 minutes per department: avg, max, p90 (percentile_approx) of wait_minutes, patient count.
- Long-wait alert when the window average passes thresholds.wait_limit_minutes[department].
Expose functions that return DataFrames for M6's run_job_b.py:
"""

def wait_stats_stream(waits_df):
    raise NotImplementedError


def wait_alerts_stream(wait_stats_df):
    raise NotImplementedError
