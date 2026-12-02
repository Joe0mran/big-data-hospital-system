@echo off
REM Owner: M1. Lists topics and describes each one.
cd /d C:\kafka
bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
bin\windows\kafka-topics.bat --describe --bootstrap-server localhost:9092
