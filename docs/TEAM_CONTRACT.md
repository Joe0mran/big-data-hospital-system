# Team Contract: Hospital Bed Occupancy Pipeline

**Version 1.1.** Everything here is frozen once all six members have acknowledged it (list at the bottom).
After that, nothing in sections 2 to 8 changes without a pull request that all six approve.
If you need a change, open the pull request, tell the group chat, and keep working against the current version until it is merged.

Why this exists: six people build six modules in parallel. Every module only needs to match the **inputs it reads** and the **outputs it writes**, exactly as written below. If you do that, integration is plugging things together, not debugging mismatches.

```
M2 events -> M1 producer -> [raw topics] -> M3 NiFi -> [clean topics] -> M4/M5 Spark -> M6 writer -> SQL Server
                                               |
                                               +-> [rejected topic]
```

---

## 1. Global naming rules

| Thing | Rule | Example |
|---|---|---|
| JSON fields, SQL columns, Python variables and functions | `snake_case`, lower case | `event_ts`, `total_beds` |
| Python constants | `UPPER_SNAKE` | `PATIENT_FLOW_SCHEMA` |
| SQL tables | lower `snake_case`, singular concept, no prefix | `wait_stats` |
| SQL views | `vw_` + what it shows | `vw_current_occupancy` |
| Kafka topics | `hospital.<stage>.<stream>` | `hospital.clean.patient_flow` |
| Department values | one of the 10 canonical codes in section 4, **UPPER_SNAKE** | `GENERAL_SURGERY` |
| Event types | UPPER | `ADMISSION`, `DISCHARGE` |
| Timestamps (clean data) | UTC ISO-8601, seconds precision, string | `2026-05-02T06:06:47Z` |
| Branches | `m<N>-<topic>` | `m3-nifi-flows` |
| Commits | `[m<N>] short imperative message` | `[m3] add department lookup` |

Never hard-code a path, topic name, password or threshold. They come from the shared settings (section 7).
Never commit passwords. The database password is read from the environment variable `HOSPITAL_DB_PASSWORD`.

---

## 2. Kafka

| Topic | Written by | Read by | Message key | Partitions |
|---|---|---|---|---|
| `hospital.raw.patient_flow` | M1 producer | M3 NiFi | `patient_id` (raw) | 3 |
| `hospital.raw.wait_times` | M1 producer | M3 NiFi | `patient_id` (raw) | 3 |
| `hospital.clean.patient_flow` | M3 NiFi | M4 job A, M5 job B | `department` (canonical) | 3 |
| `hospital.clean.wait_times` | M3 NiFi | M5 job B | `department` (canonical) | 3 |
| `hospital.rejected` | M3 NiFi | M1 reader | none | 3 |

Rules:
- Message value is **one JSON object**, UTF-8, one event per message. No arrays, no nesting.
- Broker `localhost:9092`, replication factor 1.
- Consumer group ids: NiFi `nifi-patient-flow` and `nifi-wait-times`; Spark `spark-job-a` and `spark-job-b`.
- **Do not rely on order across partitions.** Spark uses event time, and the occupancy count is a sum, so arrival order does not change the result.
- Raw topics keep the file's values **exactly as they are**, dirt included. Only NiFi cleans.

---

## 3. Event schemas

### 3.1 Raw patient flow (`hospital.raw.patient_flow`), written by M2/M1, all values are strings

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | `<patient_id>\|<event_type>\|<raw timestamp text>`. Same row repeated, same id. A readmission has a different timestamp, so a different id. |
| `event_type` | string | `ADMISSION` or `DISCHARGE` (the "Transferred" outcome is a normal `DISCHARGE`) |
| `patient_id` | string | as in the file, may be empty |
| `department` | string | as in the file (`" icu "`, `"Emergancy"`, `"?"`, blank...) |
| `event_ts` | string | as in the file, may be unparseable (`02/30/2025`, `not-a-date`, `2025-13-40`). A repaired discharge time (section 4.1) is written in the file's format `yyyy-MM-dd HH:mm:ss.ffffff`. |
| `source_row` | integer | row number in the CSV, for tracing |

### 3.2 Raw wait times (`hospital.raw.wait_times`), written by M2/M1, all values are strings

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | `<patient_id>\|WAIT\|<raw admission text>` |
| `patient_id` | string | as in the file |
| `department` | string | as in the file |
| `seen_ts` | string | the admission time as in the file (the moment the patient was seen) |
| `wait_minutes_raw` | string | the file's wait value (`"184"`, `"184 min"`, `"-20"`, empty) |
| `source_row` | integer | row number in the CSV |

### 3.3 Clean patient flow (`hospital.clean.patient_flow`), written by M3. No nulls, correct types.

| Field | Type | Notes |
|---|---|---|
| `event_id` | string | unchanged |
| `event_type` | string | `ADMISSION` or `DISCHARGE` |
| `patient_id` | string | non-empty |
| `department` | string | canonical code (section 4) |
| `event_ts` | string | UTC ISO-8601 `yyyy-MM-ddTHH:mm:ssZ` |
| `total_beds` | integer | capacity of that department (section 4) |
| `processed_ts` | string | UTC ISO-8601, when NiFi processed it |

### 3.4 Clean wait times (`hospital.clean.wait_times`), written by M3

| Field | Type | Notes |
|---|---|---|
| `event_id` | string | unchanged |
| `patient_id` | string | non-empty |
| `department` | string | canonical code |
| `arrival_ts` | string | UTC ISO-8601, `seen_ts` minus `wait_minutes` |
| `seen_ts` | string | UTC ISO-8601 |
| `wait_minutes` | integer | between 0 and 1000 |
| `processed_ts` | string | UTC ISO-8601 |

### 3.5 Rejected (`hospital.rejected`), written by M3

The original raw record (all its raw fields) plus:

| Field | Type | Values |
|---|---|---|
| `reject_reason` | string | `MISSING_FIELD`, `INVALID_EVENT_TYPE`, `BAD_TIMESTAMP`, `UNKNOWN_DEPARTMENT`, `BAD_WAIT` |
| `reject_stream` | string | `patient_flow` or `wait_times` |
| `rejected_ts` | string | UTC ISO-8601 |

M1's reader counts by `reject_reason`, so use exactly these values. Duplicates are dropped, not rejected.

---

## 4. Departments (the single source of truth)

| Code | Raw spellings that must map to it (examples) | `total_beds` | `starting_occupied` |
|---|---|---|---|
| `EMERGENCY` | `Emergency`, `Emergancy`, ` emergency ` | TBD (M2) | TBD (M2) |
| `ICU` | `ICU`, `ICU-Adults`, ` icu ` | TBD (M2) | TBD (M2) |
| `CARDIOLOGY` | `Cardiology`, `Cardiology Dept.` | TBD (M2) | TBD (M2) |
| `NEUROLOGY` | `Neurology` | TBD (M2) | TBD (M2) |
| `ONCOLOGY` | `Oncology` | TBD (M2) | TBD (M2) |
| `ORTHOPEDICS` | `Orthopedics` | TBD (M2) | TBD (M2) |
| `GENERAL_SURGERY` | `General Surgery` | TBD (M2) | TBD (M2) |
| `GYNECOLOGY` | `Gynecology`, ` gynecology ` | TBD (M2) | TBD (M2) |
| `PEDIATRICS` | `Pediatrics` | TBD (M2) | TBD (M2) |
| `DERMATOLOGY` | `Dermatology` | TBD (M2) | TBD (M2) |

- M2 fills the TBD cells **before noon on Day 1**: `total_beds` = peak patients present at once in the replay slice + 15%, rounded up. `starting_occupied` = patients already admitted and not yet discharged at the slice start.
- M2 also publishes the full variant list (every raw spelling found, one per line, with its canonical code) as the NiFi lookup source.
- `"?"`, `"Unknown"`, `"NULL"` / `"null"` and blank map to nothing and are rejected as `UNKNOWN_DEPARTMENT`. Rule of thumb: anything that is not in the variants list is rejected.
- M2 sends a blank department as an empty string `""`, never as JSON `null`, so every raw value stays a string.

**Replay slice (proposed, M2 confirms):** 2026-04-26 to 2026-06-25, the last 60 days of the file.

### 4.1 Stay-level repairs (done by M2 before sending)

Some problems belong to a whole stay, not to one event, so NiFi cannot see or fix them (a missing discharge date means there is no discharge event at all). M2 handles them when turning rows into events. No new reject reason is needed.

| Problem in the file | Rows* | Decision |
|---|---|---|
| Discharge date missing | 500 | `discharge = admission + Length_of_Stay_Days` |
| Discharge before admission | 400 | same rule: recompute from admission + `Length_of_Stay_Days` |
| Admission date unparseable | 302 | send the admission event unchanged (NiFi rejects it as `BAD_TIMESTAMP`) and send **no** discharge event |
| `Length_of_Stay_Days` outside 0..60 when a repair is needed | few | exclude the whole stay: send neither event |

\*Counts after removing exact duplicate rows (509 and 405 before). Why this rule: the stay-length column is reliable in these rows, and in the normal rows 99.4% have (discharge - admission) equal to it. Rejecting a discharge instead would leave the admission counted forever and inflate occupancy.
M2 reports how many stays were repaired and excluded in the dirt profile, and the report states this as a design decision.

---

## 5. Business rules (same numbers everywhere)

- Occupancy per department = `starting_occupied` + admissions - discharges. Clamped to 0 .. `total_beds`; every clamp is counted.
- `available = total_beds - occupied`. `occupancy_pct = occupied / total_beds * 100`, rounded to 2 decimals.
- Status: `OK` below 85, `WARNING` from 85 to under 95, `CRITICAL` 95 and above.
- Occupancy alert: only when a department **moves into** `WARNING` or `CRITICAL`.
- Wait statistics: window **1 day**, slide **6 hours**, watermark **1 hour**, per department.
- Long-wait alert: window average above the limit, default **180 minutes** for every department until the team changes it in settings.
- `day_of_week` follows Spark `dayofweek`: 1 = Sunday ... 7 = Saturday. `hour_of_day` is 0 to 23, UTC.

---

## 6. SQL Server (database `HospitalDB`)

**Spark column names equal SQL column names exactly**, so the writer needs no renaming.

| Table | Columns | Key |
|---|---|---|
| `department_ref` | `department`, `total_beds`, `starting_occupied` | `department` |
| `bed_occupancy_current` | `department`, `occupied`, `total_beds`, `available`, `occupancy_pct`, `status`, `clamp_count`, `updated_at` | `department` |
| `wait_stats` | `window_start`, `window_end`, `department`, `avg_wait_min`, `max_wait_min`, `p90_wait_min`, `patients` | `window_start`, `department` |
| `flow_by_hour` | `day_of_week`, `hour_of_day`, `department`, `admissions`, `discharges` | `day_of_week`, `hour_of_day`, `department` |
| `alerts` | `alert_ts`, `department`, `alert_type`, `severity`, `value`, `threshold`, `message` | unique (`alert_ts`, `department`, `alert_type`) |

- `alert_type`: `OCCUPANCY` or `LONG_WAIT`. `severity`: `WARNING` or `CRITICAL`.
- Login `spark_user`, connection settings from the shared settings, `encrypt=true;trustServerCertificate=true`.
- Writes are **upserts** (staging table plus MERGE) on the keys above. Replaying a batch must never create duplicates.

---

## 7. Module interfaces (the signatures)

Names and arguments below are fixed. The body is each owner's choice.

### M1: Kafka + Python
- Shared settings: `load_config() -> dict`, `get_logger(name) -> Logger`, `jdbc_url(cfg) -> str`, `jdbc_properties(cfg) -> dict`.
- Producer command: `python producer.py --start 2026-04-26 --end 2026-06-25 --seconds-per-day 10` (also `--seconds-per-day 120` for the slow demo).
- Reads from M2: `stream_events(start, end, seconds_per_day) -> Iterator[Event]`.
- Reader command: `python read_rejected.py` prints a count per `reject_reason`.
- Validation command: `python validate_pipeline.py` prints counts per stage.

### M2: Python
- `Event` = `(topic: str, key: str, value: dict)`, with `value` matching 3.1 or 3.2.
- `stream_events(start: str, end: str, seconds_per_day: float) -> Iterator[Event]`: time-ordered, paced by `seconds_per_day`.
- `load_reference() -> DataFrame` with the columns of `department_ref`.
- `ground_truth() -> dict[str, DataFrame]` with one frame per result table (6), same column names.

### M3: NiFi
- Process groups: `PG_patient_flow`, `PG_wait_times`. Every processor has a descriptive name starting with a verb (`Normalise department`, `Reject: bad timestamp`).
- Controller services: `Kafka Connection`, `JSON Reader`, `JSON Writer`, `Department Lookup`, `Capacity Lookup`, `Dedupe Cache`.
- Exports the flows as JSON, one per process group.

### M4: Spark job A
- `build_spark(app_name: str) -> SparkSession`, `read_kafka(spark, topic: str) -> DataFrame`.
- `PATIENT_FLOW_SCHEMA`, `WAIT_TIMES_SCHEMA`: Spark `StructType` matching 3.3 and 3.4.
- `occupancy_stream(events_df, ref_df) -> DataFrame`: columns exactly as `bed_occupancy_current`.
- `alerts_stream(occupancy_df) -> DataFrame`: columns exactly as `alerts`.

### M5: Spark job B
- `wait_stats_stream(waits_df) -> DataFrame`: columns exactly as `wait_stats`.
- `wait_alerts_stream(wait_stats_df) -> DataFrame`: columns exactly as `alerts`.
- `flow_by_hour_stream(events_df) -> DataFrame`: columns exactly as `flow_by_hour`.
- Views: `vw_latest_wait_per_department`, `vw_longest_waits_last_window`, `vw_wait_alerts_by_department`.

### M6: SQL Server + writer
- `write_upsert(df, table: str, keys: list[str]) -> None`: for use inside `foreachBatch`.
- Launchers: `python run_job_a.py` and `python run_job_b.py`. Query names are `job_a_occupancy`, `job_a_alerts`, `job_b_wait_stats`, `job_b_wait_alerts`, `job_b_flow_by_hour`; checkpoint folder is `<checkpoint_dir>/<query_name>`.
- Views: `vw_current_occupancy`, `vw_departments_at_risk`, `vw_latest_alerts`, `vw_busiest_hours`, `vw_flow_by_weekday`.

---

## 8. Fixtures: nobody waits for anybody

Every module's **input and output** has a small sample file in the repository, so downstream work starts on Day 1 without the upstream module running. Format: JSON lines, one event per line, about 20 rows, dirty rows included where relevant.

| Fixture | Owner | Used by |
|---|---|---|
| `raw_patient_flow_sample`, `raw_wait_times_sample` (dirty rows included) | M2 | M3, M1 |
| `clean_patient_flow_sample`, `clean_wait_times_sample` (what NiFi should output for the raw samples) | M3, from M2's samples | M4, M5 |
| `rejected_sample` (one row per `reject_reason`) | M3 | M1 |
| `bed_occupancy_current_sample`, `wait_stats_sample`, `flow_by_hour_sample`, `alerts_sample` | M4, M5 | M6 |

Rule: if you change what you write, update your fixture in the same pull request.

---

## 9. Done means

A module is done when:
1. It reads the fixture of its input and produces output that matches the fixture of its output.
2. Its names, columns and types match this contract (nothing extra, nothing missing).
3. Another member can run it from the repository with a documented command.
4. Its owner can explain every line of it out loud.

---

## 10. Working rules

- Each member works on their own branch and only edits their own module. If you need a change in someone else's module, ask them, or open a pull request they approve.
- Pull requests are short (under about 200 lines) and are read by the buddy (M1 reviews M2, M2 reviews M3, ... M6 reviews M1) within a few hours.
- A blocker over 30 minutes goes to the group chat with: what you tried, what you expected, what you got.
- Every handoff is announced in the group chat the moment it is merged ("fixtures for raw events are in").

## 11. Open items (fill in as they are decided)

| Item | Owner | Deadline | Value |
|---|---|---|---|
| `total_beds` and `starting_occupied` per department | M2 | Day 1, noon | |
| Replay slice dates confirmed | M2 | Day 1, noon | 2026-04-26 to 2026-06-25 |
| Variant list for the department lookup | M2 | Day 1, noon | |
| Dirt profile table | M2 | Day 1, noon | |
| Raw event fixtures (dirty rows included) | M2 | Day 1, evening | |
| Long-wait limit confirmed after seeing real window averages | M5 | Day 2 | 180 min |
| Counts of repaired and excluded stays (section 4.1) added to the dirt profile | M2 | Day 1, noon | |

## 12. Acknowledgement

Write your name and date when you have read it and agree.

| Member | Acknowledged |
|---|---|
| M1 | |
| M2 | |
| M3 | |
| M4 | |
| M5 | |
| M6 | |