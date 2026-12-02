# NiFi flows (M3)

Export each flow definition here:

- `patient_flow.json`: ConsumeKafka (raw.patient_flow) -> validate -> clean/normalise -> dedupe on event_id -> enrich total_beds -> PublishKafka (clean.patient_flow). Invalid records -> hospital.rejected.
- `wait_times.json`: ConsumeKafka (raw.wait_times) -> validate -> invalid to hospital.rejected -> wait_minutes = seen_ts minus arrival_ts -> PublishKafka (clean.wait_times).

Export: right-click the process group -> Download flow definition.
NiFi UI: https://localhost:8443/nifi (use localhost, not 127.0.0.1).
