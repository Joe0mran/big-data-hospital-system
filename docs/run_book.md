# Run Book - Project 12: Hospital Bed Occupancy

Owner: M1

## 1. Environment Preparation

Open PowerShell from the project root.

Activate the virtual environment:

```powershell
.\.venv\Scripts\Activate.ps1
```

Make sure the required Python packages are installed:

```powershell
python -m pip install -r requirements.txt
```

Required environment variable:

- HOSPITAL_DB_PASSWORD

Never commit database passwords to Git.

## 2. Start Order

Start the components in this order:

1. Kafka Broker
2. Apache NiFi
3. SQL Server
4. Spark Streaming Jobs
5. Python Producer

## 3. Start Kafka

Open a separate PowerShell window from the project root.

Start the Kafka Broker:

```powershell
.\kafka\start_kafka.bat
```

Keep this window open.

The Kafka KRaft storage must be formatted only once during the initial setup. Follow the initialization instructions in `setup_guide.md`.

Do not use the `first` argument or format Kafka storage during normal startup.

Create the topics only if they do not already exist:

```powershell
.\kafka\create_topics.bat
```

Verify the topics:

```powershell
& "C:\kafka\bin\windows\kafka-topics.bat" --list --bootstrap-server localhost:9092
```

Expected project topics:

- hospital.raw.patient_flow
- hospital.raw.wait_times
- hospital.clean.patient_flow
- hospital.clean.wait_times
- hospital.rejected

Each topic must have 3 partitions and replication factor 1.

## 4. Start Apache NiFi

Start NiFi:

```powershell
C:\nifi\bin\nifi.cmd start
```

Open:

https://localhost:8443/nifi

Start the following process groups:

- PG_patient_flow
- PG_wait_times

Make sure both flows are running.

## 5. Start SQL Server

Make sure the SQL Server service is running.

Open SSMS and execute the SQL setup scripts from the `sql/` folder in their documented order (`01` to `06`).

Verify that:

- Database HospitalDB exists.
- Login spark_user exists.
- TCP/IP is enabled on port 1433.
- Required database tables have been created.

Set the database password in every PowerShell session used to run components that connect to SQL Server:

```powershell
$env:HOSPITAL_DB_PASSWORD = "YOUR_ACTUAL_PASSWORD"
```

Do not commit the password or this value to Git.

## 6. Start Spark Streaming Jobs

From the project root, run:

```powershell
python spark\run_job_a.py
```

In a separate PowerShell window:

```powershell
python spark\run_job_b.py
```

Keep both streaming jobs running.

## 7. Start Python Producer

Run the replay using the agreed Team Contract interface:

```powershell
python kafka\producer.py --start 2026-04-26 --end 2026-06-25 --seconds-per-day 10
```

For a slower demonstration:

```powershell
python kafka\producer.py --start 2026-04-26 --end 2026-06-25 --seconds-per-day 120
```

The producer publishes events to:

- hospital.raw.patient_flow
- hospital.raw.wait_times

Message key: patient_id.

Message value: one JSON object per Kafka message.

Raw event values must remain unchanged.

## 8. Pipeline Validation

Run the pipeline validation script:

```powershell
python scripts\validate_pipeline.py
```

It checks:

- Raw Kafka message counts.
- Clean Kafka message counts.
- Rejected message counts.
- SQL Server table row counts.
- Pipeline reconciliation.

## 9. Rejected Messages Monitoring

Run:

```powershell
python kafka\read_rejected.py
```

The reader prints counts grouped by reject_reason.

## 10. Show Results

Run the demo:

```powershell
python scripts\demo.py
```

SQL Server views can also be inspected through SSMS.

## 11. Stop Order

Stop components gracefully after their dependent processes have stopped. Keep shared services running if another team member still needs them.

1. Stop the Python Producer.
2. Stop Spark Streaming Jobs using Ctrl+C.
3. Stop NiFi:

```powershell
C:\nifi\bin\nifi.cmd stop
```

4. Stop Kafka using Ctrl+C in its server window.
5. Stop SQL Server only when no other team member needs it.

## 12. Reset and Replay

Stop the streaming jobs before resetting their checkpoints.

The shared checkpoint directory is:

```text
C:\tmp\checkpoints
```

Reset checkpoints only when intentionally starting a fresh replay.

Database reset and table truncation must follow the approved SQL reset procedure.

Spark writes result rows to SQL Server using upserts. Replaying a batch should update matching result rows rather than insert duplicate rows, according to the table keys defined in the Team Contract.
