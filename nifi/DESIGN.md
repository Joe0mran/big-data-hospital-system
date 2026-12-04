# NiFi design (M3)

Version 1. Names follow TEAM_CONTRACT.md. Processor settings are filled in during the flow tasks.
Raw records are all strings and dirty. Only NiFi cleans them.

## Controller services

| Name | Type | Purpose |
|---|---|---|
| Kafka Connection | Kafka connection service | Broker `localhost:9092`, shared by every Kafka processor |
| JSON Reader | JsonTreeReader | Reads records from FlowFiles |
| JSON Writer | JsonRecordSetWriter | Writes records, one JSON object per record |
| Department Lookup | SimpleCsvFileLookupService | Lower-cased trimmed variant -> canonical department code |
| Capacity Lookup | SimpleCsvFileLookupService | Department -> total_beds |
| Dedupe Cache Server / Dedupe Cache | DistributedMapCacheServer / Client | Remembers event ids across batches |

## Process group PG_patient_flow

Raw topic `hospital.raw.patient_flow` -> clean topic `hospital.clean.patient_flow`.

| # | Processor name | Type | What it does | Outputs |
|---|---|---|---|---|
| 1 | Consume raw patient flow | ConsumeKafka (record mode) | Reads raw events, group `nifi-patient-flow` | success -> 2; parse failure -> log and terminate |
| 2 | Drop duplicate events | DeduplicateRecord | Key = `event_id`, across batches | non-duplicate -> 3; duplicate -> terminate |
| 3 | Normalise department and timestamp | UpdateRecord | Trim and lower-case `department`; pad date-only `event_ts` to a full time | success -> 4 |
| 4 | Look up canonical department | LookupRecord | Replace department with its canonical code | matched -> 5; unmatched -> R1 |
| 5 | Validate patient flow record | ValidateRecord | patient_id and event_id present, event_type is ADMISSION or DISCHARGE, event_ts parses | valid -> 6; invalid -> R2 |
| 6 | Convert timestamp to UTC ISO | UpdateRecord | `event_ts` -> `yyyy-MM-ddTHH:mm:ssZ` | success -> 7 |
| 7 | Look up total beds | LookupRecord | Add `total_beds` by department | success -> 8 |
| 8 | Stamp processed time | UpdateRecord | Add `processed_ts` (now, UTC) | success -> 9 |
| 9 | Publish clean patient flow | PublishKafka (record mode) | Key = `department` | success -> done |

Reject path (first failure wins):
- R1 "Set reason: unknown department" (UpdateRecord): `reject_reason = UNKNOWN_DEPARTMENT`.
- R2 "Set reason: invalid record" (UpdateRecord): `reject_reason` = MISSING_FIELD, INVALID_EVENT_TYPE or BAD_TIMESTAMP, chosen from the validation error message.
- Both set `reject_stream = patient_flow` and `rejected_ts`, then go to "Funnel rejects" -> "Publish rejected" (PublishKafka, topic `hospital.rejected`, no key).

## Process group PG_wait_times

Raw topic `hospital.raw.wait_times` -> clean topic `hospital.clean.wait_times`.

| # | Processor name | Type | What it does | Outputs |
|---|---|---|---|---|
| 1 | Consume raw wait times | ConsumeKafka (record mode) | Group `nifi-wait-times` | success -> 2 |
| 2 | Drop duplicate waits | DeduplicateRecord | Key = `event_id` | non-duplicate -> 3; duplicate -> terminate |
| 3 | Normalise department, timestamp and wait | UpdateRecord | Trim and lower-case department; pad date-only `seen_ts`; strip text from `wait_minutes_raw` ("184 min" -> 184) | success -> 4 |
| 4 | Look up canonical department | LookupRecord | Same as in patient flow | matched -> 5; unmatched -> R1 |
| 5 | Validate and compute wait | QueryRecord | Valid: wait present, number, 0 to 1000, `seen_ts` parses. Adds `wait_minutes` and `arrival_ts = seen_ts - wait_minutes` | valid -> 6; bad wait -> R3; bad timestamp -> R4 |
| 6 | Stamp processed time | UpdateRecord | Add `processed_ts` | success -> 7 |
| 7 | Publish clean wait times | PublishKafka (record mode) | Key = `department` | success -> done |

Reject path: R1 UNKNOWN_DEPARTMENT, R3 BAD_WAIT, R4 BAD_TIMESTAMP, then "Funnel rejects" -> "Publish rejected" with `reject_stream = wait_times`.

## Dirt checklist (from M2's profile)

| Dirt | Handled by | Result |
|---|---|---|
| Duplicate rows | Drop duplicate events/waits | dropped |
| Department spelling, spaces, case | Normalise + Look up canonical department | fixed |
| `?`, `Unknown`, blank department | Look up canonical department (unmatched) | UNKNOWN_DEPARTMENT |
| Date-only timestamps | Normalise ... | fixed |
| Unparseable timestamps | Validate | BAD_TIMESTAMP |
| Missing patient or event id | Validate | MISSING_FIELD |
| Wrong event type | Validate | INVALID_EVENT_TYPE |
| Text in wait ("184 min") | Normalise ... wait | fixed |
| Negative, missing or over 1000 wait | Validate and compute wait | BAD_WAIT |
| Age, gender, severity, cost dirt | not forwarded by M2 | out of scope |
| Discharge before admission, missing discharge | stay-level, not visible to NiFi | M2 and M4 decide |

## Open questions

- M2: confirm the raw fields and what `event_ts` holds when the admission date does not parse.
- M2: deliver the department variants list (lower-cased variant, canonical code).
- M1: confirm `reject_reason` values are used as written in the contract.
- Check that the cache server and DeduplicateRecord "multiple files" mode exist in the installed NiFi 2.x. If not, fall back to single-batch dedupe and say so in the report.