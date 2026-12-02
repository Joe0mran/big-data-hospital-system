# Data contract (frozen after Day 1)

Changes need the agreement of the whole team. Machine-readable schemas: `data/schemas/`.

## Kafka topics

| Topic | Written by | Read by | Key | Partitions |
|---|---|---|---|---|
| hospital.raw.patient_flow | producer (M1) | NiFi | department | 3 |
| hospital.raw.wait_times | producer (M1) | NiFi | department | 3 |
| hospital.clean.patient_flow | NiFi | Spark jobs A and B | department | 3 |
| hospital.clean.wait_times | NiFi | Spark job B | department | 3 |
| hospital.rejected | NiFi | read_rejected.py | none | 3 |

## patient_flow event
`event_id`, `event_type` (ADMISSION, DISCHARGE, TRANSFER), `patient_id`, `department`, `to_department` (TRANSFER only),
`bed_id`, `event_ts` (ISO-8601 UTC).

## wait_times event
`event_id`, `patient_id`, `department`, `triage_level` (1-5), `arrival_ts`, `seen_ts` (ISO-8601 UTC).

## Added by NiFi (clean topics)
`wait_times`: `wait_minutes` = seen_ts minus arrival_ts. `patient_flow`: `total_beds`. Both: `processed_ts`.
Department names are trimmed and upper-case; timestamps are UTC ISO-8601.

## Departments
ER, ICU, SURGERY, CARDIOLOGY, GENERAL_WARD, PEDIATRICS (numbers in `data/department_ref.csv` are placeholders).

## SQL Server tables (database HospitalDB)

| Table | Key | Written by |
|---|---|---|
| department_ref | department | seed script |
| bed_occupancy_current | department | job A |
| wait_stats | window_start, department | job B |
| flow_by_hour | day_of_week, hour_of_day, department | job B |
| alerts | alert_ts, department, alert_type (unique) | job A and job B |

## Rules
- Occupancy: ADMISSION +1, DISCHARGE -1, TRANSFER -1 source and +1 destination; clamped to 0..total_beds.
- Status: OK under 85%, WARNING 85% to 94%, CRITICAL 95% and above (config.yaml).
- Time: everything is UTC. `day_of_week` follows Spark `dayofweek` (1 = Sunday).
