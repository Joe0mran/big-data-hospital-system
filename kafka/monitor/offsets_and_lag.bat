@echo off
REM Owner: M1. Shows consumer groups with their offsets and lag.
cd /d C:\kafka
bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --all-groups
