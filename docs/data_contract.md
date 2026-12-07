# Data contract v1.1 (frozen after all six members acknowledge)

Source of truth: `docs/TEAM_CONTRACT.md`. Any change to its sections 2 to 8 needs a pull request approved by all six.
Machine-readable schemas: `data/schemas/`.

## Naming
- JSON fields, SQL columns, Python names: lower `snake_case`.
- Departments: the 10 canonical codes below, UPPER_SNAKE.
- Event types: UPPER (`ADMISSION`, `DISCHARGE`; the "Transferred" outcome is a normal `DISCHARGE`).
- Clean timestamps: UTC ISO-8601, seconds precision, string, e.g. `2026-05-02T06:06:47Z`.

## Kafka topics

| Topic | Written by | Read by | Key | Partitions |
|---|---|---|---|---|
| hospital.raw.patient_flow | M1 producer | M3 NiFi | patient_id (raw) | 3 |
| hospital.raw.wait_times | M1 producer | M3 NiFi | patient_id (raw) | 3 |
| hospital.clean.patient_flow | M3 NiFi | Spark job A, job B | department | 3 |
| hospital.clean.wait_times | M3 NiFi | Spark job B | department | 3 |
| hospital.rejected | M3 NiFi | M1 reader | none | 3 |

One JSON object per message, UTF-8, no arrays, no nesting. Raw topics keep the file values exactly as they are (dirt included); only NiFi cleans.
Broker `localhost:9092`, replication factor 1. Consumer groups: NiFi `nifi-patient-flow` and `nifi-wait-times`; Spark `spark-job-a` and `spark-job-b`.

## Raw patient_flow (all values strings)
`event_id` = `<patient_id>|<event_type>|<raw timestamp text>`, `event_type` (ADMISSION | DISCHARGE),
`patient_id` (may be empty), `department` (as in file), `event_ts` (as in file, may be unparseable; a repaired
discharge time is written as `yyyy-MM-dd HH:mm:ss.ffffff`), `source_row` (integer).

## Raw wait_times (all values strings)
`event_id` = `<patient_id>|WAIT|<raw admission text>`, `patient_id`, `department`,
`seen_ts` (admission time as in file), `wait_minutes_raw` ("184", "184 min", "-20", empty), `source_row` (integer).

## Clean patient_flow
`event_id`, `event_type`, `patient_id` (non-empty), `department` (canonical),
`event_ts` (UTC ISO-8601), `total_beds` (integer), `processed_ts`.

## Clean wait_times
`event_id`, `patient_id`, `department`, `arrival_ts` (= seen_ts minus wait_minutes), `seen_ts`,
`wait_minutes` (integer 0..1000), `processed_ts`.

## Rejected
Original raw record plus `reject_reason` (MISSING_FIELD | INVALID_EVENT_TYPE | BAD_TIMESTAMP |
UNKNOWN_DEPARTMENT | BAD_WAIT), `reject_stream` (patient_flow | wait_times), `rejected_ts`.
Duplicates are dropped, not rejected.

## Departments (single source of truth)
Numbers computed by `simulator/profile_dirt.py` (section 9) into `data/department_ref.csv`.
Every raw spelling and its code: `docs/department_variants.csv` (NiFi lookup source).
"?", "Unknown", "NULL" / "null" and blank map to nothing and are rejected as UNKNOWN_DEPARTMENT, as is anything
not in the variants list. A blank department is sent as an empty string "", never as JSON null.

| Code | total_beds | starting_occupied |
|---|---|---|
| EMERGENCY | 101 | 60 |
| ICU | 111 | 80 |
| CARDIOLOGY | 115 | 76 |
| NEUROLOGY | 103 | 75 |
| ONCOLOGY | 102 | 63 |
| ORTHOPEDICS | 102 | 74 |
| GENERAL_SURGERY | 112 | 74 |
| GYNECOLOGY | 106 | 83 |
| PEDIATRICS | 90 | 65 |
| DERMATOLOGY | 111 | 74 |

Replay slice: 2026-04-26 to 2026-06-25 (last 60 days of the file, confirmed).
total_beds = peak patients present at once in the slice + 15%, rounded up.
starting_occupied = admitted before the slice start and not yet discharged at it.

## Stay-level repairs (done by M2 before sending)

| Problem in the file | Rows* | Decision |
|---|---|---|
| Discharge date missing | 500 | discharge = admission + Length_of_Stay_Days |
| Discharge before admission | 400 | same rule: recompute from admission + Length_of_Stay_Days |
| Admission date unparseable | 302 | send the admission event unchanged (NiFi rejects it as BAD_TIMESTAMP) and send no discharge event |
| Length_of_Stay_Days outside 0..60 when a repair is needed | few | exclude the whole stay: send neither event |

\*Counts after removing exact duplicate rows (509 and 405 before). No new reject reason is needed.
M2 reports how many stays were repaired and excluded in the dirt profile.

## SQL Server tables (database HospitalDB)

| Table | Columns | Key |
|---|---|---|
| department_ref | department, total_beds, starting_occupied | department |
| bed_occupancy_current | department, occupied, total_beds, available, occupancy_pct, status, clamp_count, updated_at | department |
| wait_stats | window_start, window_end, department, avg_wait_min, max_wait_min, p90_wait_min, patients | window_start, department |
| flow_by_hour | day_of_week, hour_of_day, department, admissions, discharges | day_of_week, hour_of_day, department |
| alerts | alert_ts, department, alert_type, severity, value, threshold, message | alert_ts, department, alert_type (unique) |

`alert_type`: OCCUPANCY or LONG_WAIT. `severity`: WARNING or CRITICAL.
Login `spark_user`, connection settings from the shared settings, `encrypt=true;trustServerCertificate=true`.
Spark column names equal SQL column names. Writes are upserts (staging table + MERGE) on the keys above; replaying a batch must never create duplicates.

## Rules
- Occupancy = starting_occupied + admissions - discharges, clamped to 0..total_beds (every clamp counted).
- available = total_beds - occupied; occupancy_pct = occupied / total_beds * 100, 2 decimals.
- Status: OK below 85, WARNING 85 to under 95, CRITICAL 95 and above. Alert only on moving into WARNING or CRITICAL.
- Wait stats: window 1 day, slide 6 hours, watermark 1 hour, per department.
- Long-wait alert: window average above the limit, default 180 min for every department until the team changes it in settings.
- day_of_week follows Spark dayofweek (1 = Sunday); hour_of_day 0..23 UTC.

## Open items
- Long-wait limit (180 min) to be confirmed after seeing real window averages (M5).
- Counts of repaired and excluded stays to be added to the dirt profile (M2).
