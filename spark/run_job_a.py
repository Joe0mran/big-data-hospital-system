"""
Launcher for Spark job A.
Owner: M6

TODO (Day 2, part of the 4 h wiring task): build the session (spark.common), read clean patient_flow,
call job_a_occupancy functions and pass results to sql_writer.write_upsert inside foreachBatch.
Skip empty batches, log batch id and row count, re-raise a failed write so Spark retries.
Targets: bed_occupancy_current (key department) and alerts.
"""

pass
