# Restart test (optional, M1, Day 2)

Goal: show that a Spark job resumes from its saved offsets after a restart.

1. Run the full pipeline for a few minutes.
2. Stop one Spark job. Keep the producer running.
3. Restart the same job with the same checkpoint folder.
4. Confirm: no gap and no double count in the SQL Server tables.

Write the result (what you did, what you saw) here.
