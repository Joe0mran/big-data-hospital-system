-- Owner: M6 (Day 2, 1 h). Quality checks; also used for the idempotency test.
USE HospitalDB;
GO
-- TODO duplicates in wait_stats / flow_by_hour / alerts (should return 0 rows)
-- TODO impossible values: occupied > total_beds, occupied < 0, negative waits
