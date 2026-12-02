-- Owner: M6. Run in SSMS as an administrator (Windows login).
-- Before running: enable "SQL Server and Windows Authentication mode" and TCP/IP (port 1433), then restart the service.
-- Replace CHANGE_ME_STRONG_PASSWORD, and put the same value in the environment variable HOSPITAL_DB_PASSWORD.
IF DB_ID('HospitalDB') IS NULL CREATE DATABASE HospitalDB;
GO
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'spark_user')
    CREATE LOGIN spark_user WITH PASSWORD = 'CHANGE_ME_STRONG_PASSWORD', CHECK_POLICY = OFF;
GO
USE HospitalDB;
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'spark_user')
    CREATE USER spark_user FOR LOGIN spark_user;
ALTER ROLE db_owner ADD MEMBER spark_user;
GO
