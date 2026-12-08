-- Before running:
--   1. Enable "SQL Server and Windows Authentication mode".
--   2. Enable TCP/IP, port 1433. Restart the SQL Server service.

IF DB_ID('HospitalDB') IS NULL CREATE DATABASE HospitalDB;
GO
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'spark_user')
    CREATE LOGIN spark_user WITH PASSWORD = 'Hospital123!',
        CHECK_POLICY = OFF;
GO
USE HospitalDB;
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'spark_user')
    CREATE USER spark_user FOR LOGIN spark_user;
ALTER ROLE db_owner ADD MEMBER spark_user;
GO
-- Test the login in SSMS: connect as spark_user to HospitalDB.