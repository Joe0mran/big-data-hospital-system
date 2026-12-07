-- Day 2 Task 3: SQL views for waits. Owner: M5 (Mohannad).
-- Put this code in: sql/05_views_waits.sql (replace the whole stub)
-- Run it in SSMS against HospitalDB, after the tables exist.
--
-- It reads two tables Job B writes:
--   wait_stats: one row per department per 1-day window
--   alerts:     one row per alert that fired
-- A view is a saved SELECT. The dashboard reads views, not raw tables.
USE HospitalDB;
GO

-- View 1: the newest window for each department.
-- Answers: "how long are patients waiting in each department now?"
-- ROW_NUMBER numbers each department's windows newest first,
-- then we keep only number 1.
CREATE OR ALTER VIEW dbo.vw_latest_wait_per_department AS
SELECT department, window_start, window_end,
       avg_wait_min, max_wait_min, p90_wait_min, patients
FROM (
    SELECT ws.*,
           ROW_NUMBER() OVER (
               PARTITION BY ws.department
               ORDER BY ws.window_start DESC
           ) AS rn
    FROM dbo.wait_stats AS ws
) AS latest
WHERE rn = 1;
GO

-- View 2: every department in the single newest window overall.
-- Answers: "which departments have the longest waits right now?"
-- Read it with ORDER BY avg_wait_min DESC; a view has no own order.
CREATE OR ALTER VIEW dbo.vw_longest_waits_last_window AS
SELECT ws.department, ws.window_start, ws.window_end,
       ws.avg_wait_min, ws.max_wait_min, ws.p90_wait_min, ws.patients
FROM dbo.wait_stats AS ws
WHERE ws.window_start = (SELECT MAX(window_start) FROM dbo.wait_stats);
GO

-- View 3: long-wait alerts rolled up by department.
-- Answers: "which departments keep breaching, and how badly?"
-- Only LONG_WAIT alerts; OCCUPANCY alerts belong to Job A.
CREATE OR ALTER VIEW dbo.vw_wait_alerts_by_department AS
SELECT department,
       COUNT(*)            AS alert_count,
       MAX(alert_ts)       AS latest_alert_ts,
       MAX(value)          AS worst_avg_wait_min,
       AVG(value)          AS mean_breaching_avg_wait_min,
       MAX(threshold)      AS threshold
FROM dbo.alerts
WHERE alert_type = 'LONG_WAIT'
GROUP BY department;
GO

-- Quick check in SSMS after running this file:
--   SELECT * FROM dbo.vw_latest_wait_per_department ORDER BY department;
--   SELECT * FROM dbo.vw_longest_waits_last_window ORDER BY avg_wait_min DESC;
--   SELECT * FROM dbo.vw_wait_alerts_by_department ORDER BY alert_count DESC;
