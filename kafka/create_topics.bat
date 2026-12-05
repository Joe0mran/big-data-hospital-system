
@echo off
setlocal

REM Owner: M1. Creates all five project Kafka topics.

set "KAFKA_HOME=C:\kafka"

if not exist "%KAFKA_HOME%\bin\windows\kafka-topics.bat" (
    echo ERROR: Kafka installation not found.
    exit /b 1
)

cd /d "%KAFKA_HOME%" || exit /b 1

for %%t in (
    hospital.raw.patient_flow
    hospital.raw.wait_times
    hospital.clean.patient_flow
    hospital.clean.wait_times
    hospital.rejected
) do (
    echo Creating topic: %%t

    call bin\windows\kafka-topics.bat --create --if-not-exists --topic %%t --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

    if errorlevel 1 (
        echo ERROR: Failed to create topic %%t
        exit /b 1
    )
)

echo.
echo Project Kafka topics:
echo.

call bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092

endlocal
