-- Day 2 Task 1: occupancy and busiest-hours views. Owner: M6.
-- Put this code in: sql/04_views_occupancy.sql (replace the stub)
-- Run in SSMS after 02. A view is a saved SELECT; the dashboard
-- reads views, not raw tables.
USE HospitalDB;
GO

-- View 1: current occupancy and available beds per department.
-- Answers: "which departments are full, and where are free beds?"
CREATE OR ALTER VIEW dbo.vw_current_occupancy AS
SELECT department, occupied, total_beds, available,
       occupancy_pct, status, clamp_count, updated_at
FROM dbo.bed_occupancy_current;
GO

-- View 2: departments in WARNING (85%+) or CRITICAL (95%+).
-- Answers: "which departments need attention now?"
CREATE OR ALTER VIEW dbo.vw_departments_at_risk AS
SELECT department, occupied, total_beds, available,
       occupancy_pct, status, updated_at
FROM dbo.bed_occupancy_current
WHERE status IN ('WARNING', 'CRITICAL');
GO

-- View 3: the 20 newest alerts, both types.
-- ROW_NUMBER numbers alerts newest first; keep 1..20.
-- Read it with ORDER BY alert_ts DESC; a view has no own order.
CREATE OR ALTER VIEW dbo.vw_latest_alerts AS
SELECT alert_ts, department, alert_type, severity,
       value, threshold, message
FROM (
    SELECT a.*,
           ROW_NUMBER() OVER (ORDER BY a.alert_ts DESC) AS rn
    FROM dbo.alerts AS a
) AS latest
WHERE rn <= 20;
GO

-- View 4: top 5 busiest hours per department.
-- Busiest = admissions + discharges. Expect close numbers:
-- this dataset is spread almost evenly over hours. Report the
-- real numbers anyway; flat is the honest answer.
CREATE OR ALTER VIEW dbo.vw_busiest_hours AS
SELECT department, day_of_week, hour_of_day,
       admissions, discharges, total_activity
FROM (
    SELECT f.department, f.day_of_week, f.hour_of_day,
           f.admissions, f.discharges,
           f.admissions + f.discharges AS total_activity,
           ROW_NUMBER() OVER (
               PARTITION BY f.department
               ORDER BY f.admissions + f.discharges DESC,
                        f.day_of_week, f.hour_of_day
           ) AS rn
    FROM dbo.flow_by_hour AS f
) AS ranked
WHERE rn <= 5;
GO

-- View 5: admissions vs discharges by weekday, all departments.
-- day_of_week: 1 = Sunday ... 7 = Saturday.
CREATE OR ALTER VIEW dbo.vw_flow_by_weekday AS
SELECT day_of_week,
       SUM(admissions) AS admissions,
       SUM(discharges) AS discharges
FROM dbo.flow_by_hour
GROUP BY day_of_week;
GO

-- Quick checks in SSMS after running this file:
--   SELECT * FROM dbo.vw_current_occupancy ORDER BY occupancy_pct DESC;
--   SELECT * FROM dbo.vw_departments_at_risk;
--   SELECT * FROM dbo.vw_latest_alerts ORDER BY alert_ts DESC;
--   SELECT * FROM dbo.vw_busiest_hours
--     ORDER BY department, total_activity DESC;
--   SELECT * FROM dbo.vw_flow_by_weekday ORDER BY day_of_week;
