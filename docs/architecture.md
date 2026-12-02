# Architecture

```
Python simulator (M2) --next_events()--> producer (M1)
        |
        v
Kafka raw topics: hospital.raw.patient_flow, hospital.raw.wait_times
        |
        v
NiFi (M3): validate -> clean -> dedupe -> enrich -> publish      invalid -> hospital.rejected
        |
        v
Kafka clean topics: hospital.clean.patient_flow, hospital.clean.wait_times
        |
        +--> Spark job A (M4): running occupancy, status, occupancy alerts
        +--> Spark job B (M5): wait statistics, long-wait alerts, hour/weekday patterns
                |
                v   (M6 launchers + write_upsert: staging table + MERGE)
SQL Server HospitalDB: bed_occupancy_current, wait_stats, flow_by_hour, alerts, department_ref
        |
        v
SQL views / demo.py / charts
```

Replace this with a drawn diagram (`architecture.png`) for the report.
