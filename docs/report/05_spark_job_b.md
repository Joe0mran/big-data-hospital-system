# Spark Job B: waits and patterns (M5)

## Purpose

Job B answers two questions from the clean data NiFi produces: how long are
patients waiting in each department, and when do admissions and discharges
happen during the week. If a department's average wait gets too long, Job B
also writes one alert row. My files are `spark/job_b_waits.py`,
`spark/job_b_patterns.py`, the tests in `spark/tests/test_job_b.py`, and the
SQL views in `sql/05_views_waits.sql`.

## How it works

```text
hospital.clean.wait_times
        |
        v
parse_wait_times          text -> typed columns, bad rows dropped,
        |                 1-hour watermark on seen_ts
        v
wait_stats_stream         1-day window sliding 6 hours, per department:
        |                 avg / max / p90 wait, patient count
        +----------------> wait_stats table
        v
wait_alerts_stream        window average > 180 -> one LONG_WAIT alert
                          -> alerts table

hospital.clean.patient_flow
        |
        v
parse_patient_flow  ->  flow_by_hour_stream
                        admissions + discharges per department,
                        by weekday and hour -> flow_by_hour table
```

Parsing comes first because Kafka gives JSON text, and Spark cannot window
text. `from_json` with M4's schema turns one message into columns, then the
timestamps are cast to real timestamps. Rows that break the contract are
dropped: empty ids, a department outside the 10 canonical departments,
unparseable times, arrival after seen time, wait outside 0–1000 minutes, or a
repeated `event_id`. Rejecting dirty raw rows is NiFi's job; my job only reads
clean data, so dropping here is enough.

The statistics use a 1-day window sliding every 6 hours, grouped by
department. The replay slice is 2026-04-26 to 2026-06-25, with only about 130
patients per day over 10 departments. A 15-minute window would hold almost
nobody, so its average would mean nothing. A day window holds roughly 13
patients per department, and sliding 6 hours gives a fresh picture four times
a day. Output columns are exactly the `wait_stats` table columns.

Alerts read the statistics output. The average wait in the data is about 152
minutes, so the limit is 180 minutes flat for every department. Only a
genuinely bad window breaches it. Alerting per patient would be wrong: 180
minutes would flag a large share of single patients.

For patterns, I count admissions and discharges separately per department,
weekday and hour. Weekday is Spark `dayofweek` (1 = Sunday) and hour is UTC.
The result is flat, with no clear busy hour. That is the real answer for this
dataset, because admissions are spread almost evenly over hours and weekdays.
It is not a bug in the counting; the hand counts in my tests match.

[screenshot: check_day2 / Spark UI]

## Key code or settings explained

The numbers are constants at the top of the file, from the team contract:
watermark `"1 hour"`, window `"1 day"`, slide `"6 hours"`, limit `180`. The
watermark means an event more than 1 hour behind the newest `seen_ts` is
dropped, so Spark can close old windows. It is set once, in parsing.

```python
.groupBy(F.window(F.col("seen_ts"), WINDOW, SLIDE).alias("w"),
         F.col("department"))
.agg(F.avg("wait_minutes").alias("avg_wait_min"),
     F.max("wait_minutes").alias("max_wait_min"),
     F.percentile_approx("wait_minutes", 0.9).alias("p90_wait_min"),
     F.count("*").alias("patients"))
```

This grouping is a wide transformation, so Spark shuffles rows.
`percentile_approx` gives the p90: 90% of patients waited that long or less.
It is the approximate, streaming-safe version instead of sorting every value.

For streaming, the trigger is 10 seconds, shuffle partitions are 4, and each
query has its own checkpoint folder (`job_b_wait_stats`, `job_b_wait_alerts`,
`job_b_flow_by_hour`), so a restart resumes instead of duplicating rows.

On sample data on my PC, EMERGENCY gave avg 168.75, max 300, p90 300, with
8 patients; ICU avg 35; CARDIOLOGY avg 125. The sample produced 0 alerts,
and a test window with average 200 fired exactly one alert. Hour counts
matched hand counts, for example day 1, hour 1, EMERGENCY: 2 admissions and
1 discharge. Pytest: 3 passed.

## Problems we hit and how we fixed them

First, `to_timestamp` crashes the whole batch on one bad time in Spark 4, so
I used `try_to_timestamp`, which gives null, and the filters drop that row.
Second, setting the watermark again in the statistics step made Spark reject
the query, so it is set once in parsing. Third, `config.yaml` still had old
placeholder values (10-minute watermark, 15-minute windows, per-department
limits), which conflict with the contract, so my code uses the contract
numbers directly.

The hardest problem was on Windows. Spark 4.2.1 ships Hadoop 3.5.0, but my
installed `winutils.exe` and `hadoop.dll` were old, so streaming file listing
failed with a DLL-not-found error. Batch jobs still worked, which made it
confusing. Replacing them with Hadoop 3.5.0 native files fixed it, and the
streaming check then passed with its checkpoint folder created. That check
streamed only 12 sample rows at 1.4 rows/sec; that is a sample rate, not the
replay rate.

## Limits and what we would improve

The SQL views (latest wait per department, longest waits in the last window,
alerts by department) were tested in SQLite, not yet in SQL Server through
SSMS. The live end-to-end run also depends on M6's launcher and SQL writer,
which were still stubs on main on the evening of 7 December, so my jobs are
proven on samples and tests, not yet in the full pipeline. There is also no
CRITICAL long-wait level, because the contract does not define one, so every
long-wait alert is WARNING. With more time I would confirm the 180 limit
against real window averages from the full replay, and record the real
rows/sec from the Spark UI during that replay.
