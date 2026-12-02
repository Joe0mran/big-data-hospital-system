@echo off
REM Owner: M1. Usage: tail_topic.bat hospital.clean.patient_flow
cd /d C:\kafka
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic %1
