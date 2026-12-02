# Hospital Bed Occupancy Analytics (Big Data Project 12)

Real-time pipeline that watches hospital bed usage and answers four questions:
which departments are nearly full, how many beds are free now, where patients wait too long,
and which hours and weekdays are busiest.

```
Python simulator -> Kafka (raw) -> NiFi (ETL) -> Kafka (clean) -> PySpark Streaming -> SQL Server -> SQL queries / charts
```

Stack: Kafka 4.x (KRaft), NiFi 2.x, Python, PySpark (pip), SQL Server + SSMS. No Docker.
Install steps and versions: `docs/setup_guide.md`.

## Team ownership

| Member | Owns | Technologies |
|---|---|---|
| M1 | `config/`, `kafka/`, `scripts/validate_pipeline.py`, `docs/setup_guide.md`, `docs/run_book.md` | Kafka, Python |
| M2 | `data/`, `simulator/`, `scripts/demo.py`, `scripts/plot_wait_trend.py` | Python |
| M3 | `nifi/` | NiFi |
| M4 | `spark/common.py`, `spark/job_a_occupancy.py`, job A tests | Spark |
| M5 | `spark/job_b_*.py`, job B tests, `sql/05_views_waits.sql` | Spark, SQL |
| M6 | `sql/` (except 05), `spark/sql_writer.py`, `spark/run_job_*.py` | SQL Server, Spark |

## Start order (every run)

1. Kafka (`kafka\start_kafka.bat`), topics created once (`kafka\create_topics.bat`)
2. NiFi flows started
3. SQL Server running (database created with `sql/01` to `sql/06`)
4. Spark jobs: `python spark/run_job_a.py` and `python spark/run_job_b.py`
5. Producer: `python kafka/producer.py --mode replay`

Details: `docs/run_book.md`.

## Rules

- `docs/data_contract.md` is frozen after Day 1. Changes need the whole team.
- One branch per member (`m1-kafka`, `m2-simulator`, `m3-nifi`, `m4-spark-a`, `m5-spark-b`, `m6-sql`), short pull requests, another member reads each one.
- Never commit passwords. The database password comes from the environment variable `HOSPITAL_DB_PASSWORD`.
- Anything nobody on the team can explain in the discussion costs the whole team marks.
