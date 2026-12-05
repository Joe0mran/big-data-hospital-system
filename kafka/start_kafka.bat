@echo off
setlocal

REM Owner: M1. Starts Kafka in KRaft mode.

set "KAFKA_HOME=C:\kafka"
set "KAFKA_HEAP_OPTS=-Xms1G -Xmx1G"

if not exist "%KAFKA_HOME%\bin\windows\kafka-server-start.bat" (
    echo ERROR: Kafka installation not found at %KAFKA_HOME%
    exit /b 1
)

cd /d "%KAFKA_HOME%" || exit /b 1

echo Starting Kafka Broker...

call bin\windows\kafka-server-start.bat config\server.properties

endlocal