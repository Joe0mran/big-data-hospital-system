@echo off
REM Owner: M1. Creates the 5 project topics (run once, after Kafka is up).
set KAFKA_HOME=C:\kafka
cd /d %KAFKA_HOME%
for %%t in (hospital.raw.patient_flow hospital.raw.wait_times hospital.clean.patient_flow hospital.clean.wait_times hospital.rejected) do (
  bin\windows\kafka-topics.bat --create --if-not-exists --topic %%t --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
)
bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
