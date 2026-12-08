-- Day 2 Task 2: quality checks. Owner: M6.
-- Put this code in: sql/06_quality_checks.sql (replace the stub)
-- Run in SSMS any time after data lands. Every query here must
-- return 0 rows (or a count of 0). A row back means a bug:
-- duplicates mean the MERGE key failed, impossible values mean
-- a Spark job wrote something the contract forbids.
-- Also used for the Day 2 Task 4 idempotency test: replay the
-- same micro-batch twice, row counts must not change.
USE HospitalDB;
GO

-- 1. Duplicate keys (should return 0 rows each).
SELECT department, COUNT(*) AS n
FROM dbo.bed_occupancy_current
GROUP BY department HAVING COUNT(*) > 1;

SELECT window_start, department, COUNT(*) AS n
FROM dbo.wait_stats
GROUP BY window_start, department HAVING COUNT(*) > 1;

SELECT day_of_week, hour_of_day, department, COUNT(*) AS n
FROM dbo.flow_by_hour
GROUP BY day_of_week, hour_of_day, department HAVING COUNT(*) > 1;

SELECT alert_ts, department, alert_type, COUNT(*) AS n
FROM dbo.alerts
GROUP BY alert_ts, department, alert_type HAVING COUNT(*) > 1;

-- 2. Impossible occupancy values.
SELECT * FROM dbo.bed_occupancy_current
WHERE occupied < 0
   OR occupied > total_beds
   OR available <> total_beds - occupied
   OR occupancy_pct < 0 OR occupancy_pct > 100
   OR status NOT IN ('OK', 'WARNING', 'CRITICAL');

-- Status must match the percentage: OK <85, WARNING 85-<95,
-- CRITICAL >=95 (contract section 5).
SELECT * FROM dbo.bed_occupancy_current
WHERE (occupancy_pct < 85 AND status <> 'OK')
   OR (occupancy_pct >= 85 AND occupancy_pct < 95
       AND status <> 'WARNING')
   OR (occupancy_pct >= 95 AND status <> 'CRITICAL');

-- 3. Impossible wait values.
SELECT * FROM dbo.wait_stats
WHERE avg_wait_min < 0 OR max_wait_min < 0 OR p90_wait_min < 0
   OR patients <= 0
   OR window_end <= window_start;

-- 4. Impossible flow values.
SELECT * FROM dbo.flow_by_hour
WHERE day_of_week < 1 OR day_of_week > 7
   OR hour_of_day < 0 OR hour_of_day > 23
   OR admissions < 0 OR discharges < 0;

-- 5. Impossible alert values.
SELECT * FROM dbo.alerts
WHERE alert_type NOT IN ('OCCUPANCY', 'LONG_WAIT')
   OR severity NOT IN ('WARNING', 'CRITICAL')
   OR value <= threshold;

-- 6. Departments must be the 10 canonical codes everywhere.
SELECT DISTINCT department FROM dbo.bed_occupancy_current
WHERE department NOT IN (
    'EMERGENCY', 'ICU', 'CARDIOLOGY', 'NEUROLOGY', 'ONCOLOGY',
    'ORTHOPEDICS', 'GENERAL_SURGERY', 'GYNECOLOGY', 'PEDIATRICS',
    'DERMATOLOGY');

SELECT DISTINCT department FROM dbo.wait_stats
WHERE department NOT IN (
    'EMERGENCY', 'ICU', 'CARDIOLOGY', 'NEUROLOGY', 'ONCOLOGY',
    'ORTHOPEDICS', 'GENERAL_SURGERY', 'GYNECOLOGY', 'PEDIATRICS',
    'DERMATOLOGY');

-- 7. Row counts, for the idempotency test. Run before and after
-- replaying the same batch: every count must stay the same.
SELECT 'bed_occupancy_current' AS table_name, COUNT(*) AS rows_now
FROM dbo.bed_occupancy_current
UNION ALL
SELECT 'wait_stats', COUNT(*) FROM dbo.wait_stats
UNION ALL
SELECT 'flow_by_hour', COUNT(*) FROM dbo.flow_by_hour
UNION ALL
SELECT 'alerts', COUNT(*) FROM dbo.alerts;
GO

SELECT COUNT(*) FROM dbo.department_ref;