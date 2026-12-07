# Project 12 - Tools and Setup Guide (Windows, no Docker)

Pipeline: **Python simulator -> Kafka -> NiFi -> Kafka -> PySpark -> SQL Server (SSMS)**

Everyone installs the same versions. After installing, write your exact versions in the table below and share it with the team.

| Tool | Version to use | Who needs it | Port |
|---|---|---|---|
| JDK (Java) | **21** (one JDK covers everything) | everyone | - |
| Python | 3.10 or newer (3.11 / 3.12 recommended) | everyone | - |
| PySpark (pip) | latest 4.x | M4, M5, M6 (M1 to test) | - |
| Apache Kafka | latest 4.x (binary, KRaft mode) | everyone (M1 hosts) | 9092 |
| Apache NiFi | latest 2.x (binary zip) | M3 (M1 to test) | 8443 |
| SQL Server Developer + SSMS | any recent | M6 (M4, M5 to test) | 1433 |

> Why JDK 21: NiFi 2.x needs Java 21, Kafka 4.x needs 17+, PySpark 4.x needs 17+. Java 21 satisfies all three.

---

## 1. Java (JDK 21)

1. Install a JDK 21 (Eclipse Temurin / Adoptium is fine).
2. Set `JAVA_HOME` to the JDK folder and add `%JAVA_HOME%\bin` to `Path`.
3. Check: `java -version` shows 21.

## 2. Python + PySpark (pip only, no separate Spark install)

Create and activate the virtual environment, then install all required project libraries:


```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

**Important:** `pyodbc` also requires Microsoft ODBC Driver 18 for SQL Server to be installed separately.

Check the PySpark version:

```powershell
python -c "import pyspark; print(pyspark.__version__)"
```

**Spark needs two extra packages** (Kafka source + SQL Server driver). Pass them when creating the session; Spark downloads them on first run (internet needed once):

```python
from pyspark.sql import SparkSession
import pyspark

kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"   # must match your PySpark version
mssql_pkg = "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11"                     # newer 12.x jre11 also fine

spark = (SparkSession.builder.master("local[*]").appName("hospital")
         .config("spark.jars.packages", f"{kafka_pkg},{mssql_pkg}")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
```

SQL Server URL (the driver encrypts by default, so a local server needs `trustServerCertificate`):

```text
jdbc:sqlserver://localhost:1433;databaseName=HospitalDB;encrypt=true;trustServerCertificate=true
```

Use SQL login (`spark_user`), not Windows login. Keep checkpoint folders on a local path such as `C:\tmp\checkpoints\jobA`.

**Windows only:** if Spark errors mention `winutils.exe` or `NativeIO`, put `winutils.exe` and `hadoop.dll` (matching your Hadoop version) in `C:\hadoop\bin` and set `HADOOP_HOME=C:\hadoop`.

## 3. Apache Kafka (KRaft, no ZooKeeper)

1. Download the binary from https://kafka.apache.org/downloads and extract to **`C:\kafka`** (short path, avoids Windows path-length errors).

2. Start it (first time: generate an ID and format storage):

```powershell
cd C:\kafka
bin\windows\kafka-storage.bat random-uuid
bin\windows\kafka-storage.bat format --standalone -t <UUID-from-above> -c config\server.properties
bin\windows\kafka-server-start.bat config\server.properties
```

Next times, only the last command. Keep that window open.

3. Create the topics (new window):

```cmd
for %t in (hospital.raw.patient_flow hospital.raw.wait_times hospital.clean.patient_flow hospital.clean.wait_times hospital.rejected) do bin\windows\kafka-topics.bat --create --topic %t --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

(inside a `.bat` file write `%%t`)

4. Test:

```powershell
bin\windows\kafka-console-producer.bat --topic hospital.raw.patient_flow --bootstrap-server localhost:9092
bin\windows\kafka-console-consumer.bat --topic hospital.raw.patient_flow --from-beginning --bootstrap-server localhost:9092
```

> Kafka is not designed mainly for native Windows. If the `.bat` scripts give trouble, run Kafka inside **WSL2** with the Linux scripts (`bin/...sh`); NiFi and Spark on Windows still reach it at `localhost:9092`.

## 4. Apache NiFi

1. Download the binary zip from https://nifi.apache.org/download/ and extract to **`C:\nifi`**.
2. Set your own login (password must be 12+ characters), then start:

```powershell
cd C:\nifi\bin
nifi.cmd set-single-user-credentials admin YourPassword12+
nifi.cmd start
```

3. Open **https://localhost:8443/nifi** (use `localhost`, not `127.0.0.1`; accept the browser certificate warning). The first start takes a minute or two.
4. Stop with `nifi.cmd stop`. Logs: `C:\nifi\logs\nifi-app.log`.

> Processor names differ by version: NiFi 2.x uses `ConsumeKafka` / `PublishKafka`. Follow the names shown in your UI.

## 5. SQL Server + SSMS

1. Install **SQL Server Developer** (free) and **SSMS**.
2. In SSMS: right-click the server -> Properties -> Security -> choose **SQL Server and Windows Authentication mode**.
3. Open **SQL Server Configuration Manager** -> SQL Server Network Configuration -> Protocols -> enable **TCP/IP** (port 1433) -> restart the SQL Server service.
4. In SSMS: create database `HospitalDB`, then a login `spark_user` (Security -> Logins) with `db_owner` on `HospitalDB`.
5. Check: connect in SSMS as `spark_user` to `localhost,1433`.

---

## Start order (every run)

1. Kafka  ->  2. NiFi (flow started)  ->  3. SQL Server running  ->  4. Spark jobs  ->  5. Python simulator

## Setup checklist (tick before Day 2)

- [ ] `java -version` = 21
- [ ] `pyspark.__version__` printed and shared with the team
- [ ] Kafka running, 5 topics exist, console producer/consumer works
- [ ] NiFi UI opens at https://localhost:8443/nifi
- [ ] SSMS connects as `spark_user` via `localhost,1433`
- [ ] A one-line PySpark read from SQL Server works (proves the JDBC driver + login)
