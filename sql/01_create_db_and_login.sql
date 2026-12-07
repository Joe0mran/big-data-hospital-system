-- Day 1 Task 1: database and login. Owner: M6.
-- Put this code in: sql/01_create_db_and_login.sql
-- Run in SSMS as an administrator (Windows login), FIRST of 01-06.
--
-- Before running:
--   1. Enable "SQL Server and Windows Authentication mode".
--   2. Enable TCP/IP, port 1433. Restart the SQL Server service.
--   3. Replace CHANGE_ME_STRONG_PASSWORD below with a strong
--      password, and set the SAME value in the environment
--      variable HOSPITAL_DB_PASSWORD. Never commit the real one.
IF DB_ID('HospitalDB') IS NULL CREATE DATABASE HospitalDB;
GO
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'spark_user')
    CREATE LOGIN spark_user WITH PASSWORD = 'CHANGE_ME_STRONG_PASSWORD',
        CHECK_POLICY = OFF;
GO
USE HospitalDB;
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'spark_user')
    CREATE USER spark_user FOR LOGIN spark_user;
ALTER ROLE db_owner ADD MEMBER spark_user;
GO
-- Test the login in SSMS: connect as spark_user to HospitalDB.
