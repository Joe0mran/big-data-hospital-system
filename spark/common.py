"""
Shared Spark module used by every Spark job.
Owner: M4

TODO (Day 1, 4 h):
- build_spark(app_name): SparkSession with spark.jars.packages = Kafka package (version = installed PySpark)
  + the SQL Server driver from config, master and shuffle partitions from config.
- read_kafka(spark, topic): readStream from Kafka, returns the raw key/value DataFrame.
- PATIENT_FLOW_SCHEMA and WAIT_TIMES_SCHEMA as StructType matching data/schemas/*.json.
Test by reading a topic and printing rows. M5 uses this from Day 1 evening.
"""

pass
