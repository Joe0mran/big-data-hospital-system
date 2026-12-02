# Run book (M1)

Start order for the demo. One window per step.

1. **Kafka:** `kafka\start_kafka.bat` (first time: `kafka\start_kafka.bat first`), then once: `kafka\create_topics.bat`.
2. **NiFi:** `C:\nifi\bin\nifi.cmd start`, open https://localhost:8443/nifi, start both flows.
3. **SQL Server:** service running; databases and tables created with `sql/01` to `sql/06`. Set `HOSPITAL_DB_PASSWORD`.
4. **Spark jobs:** `python spark/run_job_a.py` and `python spark/run_job_b.py`.
5. **Producer:** `python kafka/producer.py --mode replay` (weekly patterns) or `--mode live` (beds changing in real time). Add `--dirty` to show rejected records.
6. **Show results:** `python scripts/demo.py`, or the views in SSMS.

Stop in reverse order. To reset: delete `spark/checkpoints/` and truncate the result tables.
