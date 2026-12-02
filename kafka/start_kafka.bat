@echo off
REM Owner: M1. Starts Kafka in KRaft mode. Adjust KAFKA_HOME if Kafka is not in C:\kafka.
REM First time only: run  start_kafka.bat first   (generates a cluster id and formats storage)
set KAFKA_HOME=C:\kafka
cd /d %KAFKA_HOME%
if "%1"=="first" (
  for /f %%i in ('bin\windows\kafka-storage.bat random-uuid') do set CLUSTER_ID=%%i
  bin\windows\kafka-storage.bat format --standalone -t %CLUSTER_ID% -c config\server.properties
)
bin\windows\kafka-server-start.bat config\server.properties
