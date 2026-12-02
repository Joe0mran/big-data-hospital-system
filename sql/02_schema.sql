-- Owner: M6. The 5 result tables. Keys are what write_upsert() merges on.
USE HospitalDB;
GO

CREATE TABLE dbo.department_ref (
    department        VARCHAR(30) NOT NULL PRIMARY KEY,
    total_beds        INT         NOT NULL,
    starting_occupied INT         NOT NULL
);

CREATE TABLE dbo.bed_occupancy_current (
    department    VARCHAR(30)  NOT NULL PRIMARY KEY,
    occupied      INT          NOT NULL,
    total_beds    INT          NOT NULL,
    available     INT          NOT NULL,
    occupancy_pct DECIMAL(5,2) NOT NULL,
    status        VARCHAR(10)  NOT NULL,      -- OK, WARNING, CRITICAL
    updated_at    DATETIME2    NOT NULL
);

CREATE TABLE dbo.wait_stats (
    window_start DATETIME2    NOT NULL,
    window_end   DATETIME2    NOT NULL,
    department   VARCHAR(30)  NOT NULL,
    avg_wait_min DECIMAL(8,2) NOT NULL,
    max_wait_min DECIMAL(8,2) NOT NULL,
    p90_wait_min DECIMAL(8,2) NOT NULL,
    patients     INT          NOT NULL,
    CONSTRAINT pk_wait_stats PRIMARY KEY (window_start, department)
);

CREATE TABLE dbo.flow_by_hour (
    day_of_week TINYINT     NOT NULL,         -- 1 = Sunday ... 7 = Saturday (same as Spark dayofweek)
    hour_of_day TINYINT     NOT NULL,         -- 0..23
    department  VARCHAR(30) NOT NULL,
    admissions  INT         NOT NULL,
    discharges  INT         NOT NULL,
    CONSTRAINT pk_flow_by_hour PRIMARY KEY (day_of_week, hour_of_day, department)
);

CREATE TABLE dbo.alerts (
    alert_id   INT IDENTITY(1,1) PRIMARY KEY,
    alert_ts   DATETIME2     NOT NULL,
    department VARCHAR(30)   NOT NULL,
    alert_type VARCHAR(20)   NOT NULL,        -- OCCUPANCY or LONG_WAIT
    severity   VARCHAR(10)   NOT NULL,        -- WARNING or CRITICAL
    value      DECIMAL(8,2)  NOT NULL,
    threshold  DECIMAL(8,2)  NOT NULL,
    message    NVARCHAR(200) NULL,
    CONSTRAINT uq_alerts UNIQUE (alert_ts, department, alert_type)   -- merge key for write_upsert
);
GO
