-- Day 1 Task 2: schema. Owner: M6.
-- Put this code in: sql/02_schema.sql (replace the old file)
-- Run in SSMS after 01. Safe to re-run: existing tables are kept.
--
-- The 5 contract tables (section 6), exact names and columns.
-- Spark column names equal these column names, no renaming.
-- Keys are what write_upsert() MERGEs on, so replaying a batch
-- updates rows instead of duplicating them.
-- No staging tables here: write_upsert() creates a unique
-- staging table per micro-batch and drops it after the MERGE,
-- so Job A and Job B writing alerts cannot collide.
USE HospitalDB;
GO

IF OBJECT_ID('dbo.department_ref', 'U') IS NULL
CREATE TABLE dbo.department_ref (
    department        VARCHAR(30) NOT NULL PRIMARY KEY,
    total_beds        INT         NOT NULL,
    starting_occupied INT         NOT NULL
);
GO

IF OBJECT_ID('dbo.bed_occupancy_current', 'U') IS NULL
CREATE TABLE dbo.bed_occupancy_current (
    department    VARCHAR(30)  NOT NULL PRIMARY KEY,
    occupied      INT          NOT NULL,
    total_beds    INT          NOT NULL,
    available     INT          NOT NULL,
    occupancy_pct DECIMAL(5,2) NOT NULL,
    status        VARCHAR(10)  NOT NULL,  -- OK, WARNING, CRITICAL
    clamp_count   INT          NOT NULL,  -- times occupancy hit 0/total
    updated_at    DATETIME2    NOT NULL,
    CONSTRAINT ck_occupancy_status
        CHECK (status IN ('OK', 'WARNING', 'CRITICAL'))
);
GO

IF OBJECT_ID('dbo.wait_stats', 'U') IS NULL
CREATE TABLE dbo.wait_stats (
    window_start DATETIME2    NOT NULL,
    window_end   DATETIME2    NOT NULL,
    department   VARCHAR(30)  NOT NULL,
    avg_wait_min DECIMAL(8,2) NOT NULL,
    max_wait_min INT          NOT NULL,
    p90_wait_min INT          NOT NULL,
    patients     INT          NOT NULL,
    CONSTRAINT pk_wait_stats PRIMARY KEY (window_start, department)
);
GO

IF OBJECT_ID('dbo.flow_by_hour', 'U') IS NULL
CREATE TABLE dbo.flow_by_hour (
    day_of_week TINYINT     NOT NULL,  -- 1 = Sunday ... 7 = Saturday
    hour_of_day TINYINT     NOT NULL,  -- 0..23, UTC
    department  VARCHAR(30) NOT NULL,
    admissions  INT         NOT NULL,
    discharges  INT         NOT NULL,
    CONSTRAINT pk_flow_by_hour
        PRIMARY KEY (day_of_week, hour_of_day, department)
);
GO

-- No alert_id: the contract columns are exactly these 7, and the
-- unique key below is what write_upsert() MERGEs on.
IF OBJECT_ID('dbo.alerts', 'U') IS NULL
CREATE TABLE dbo.alerts (
    alert_ts   DATETIME2     NOT NULL,
    department VARCHAR(30)   NOT NULL,
    alert_type VARCHAR(20)   NOT NULL,  -- OCCUPANCY or LONG_WAIT
    severity   VARCHAR(10)   NOT NULL,  -- WARNING or CRITICAL
    value      DECIMAL(8,2)  NOT NULL,
    threshold  DECIMAL(8,2)  NOT NULL,
    message    NVARCHAR(500) NOT NULL,
    CONSTRAINT uq_alerts UNIQUE (alert_ts, department, alert_type),
    CONSTRAINT ck_alerts_type
        CHECK (alert_type IN ('OCCUPANCY', 'LONG_WAIT')),
    CONSTRAINT ck_alerts_severity
        CHECK (severity IN ('WARNING', 'CRITICAL'))
);
GO
