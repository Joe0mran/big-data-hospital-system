"""Shared Spark module used by every Spark job. Owner: M4."""

import os
import re

import pyspark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from config.settings import load_config


# Clean patient-flow layout from the team contract.
PATIENT_FLOW_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_type", StringType(), nullable=False),
    StructField("patient_id", StringType(), nullable=False),
    StructField("department", StringType(), nullable=False),
    StructField("event_ts", StringType(), nullable=False),
    StructField("total_beds", IntegerType(), nullable=False),
    StructField("processed_ts", StringType(), nullable=False),
])


# Clean wait-times layout from the team contract.
WAIT_TIMES_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("patient_id", StringType(), nullable=False),
    StructField("department", StringType(), nullable=False),
    StructField("arrival_ts", StringType(), nullable=False),
    StructField("seen_ts", StringType(), nullable=False),
    StructField("wait_minutes", IntegerType(), nullable=False),
    StructField("processed_ts", StringType(), nullable=False),
])


def build_spark(app_name: str) -> SparkSession:
    """Create a Spark session with the configured Kafka and SQL Server packages."""
    cfg = load_config()
    spark_cfg = cfg["spark"]

    # Use the pip-installed Spark version, not a separate SPARK_HOME install.
    os.environ.pop("SPARK_HOME", None)

    kafka_package = (
        "org.apache.spark:spark-sql-kafka-0-10_2.13:"
        f"{pyspark.__version__}"
    )
    packages = f"{kafka_package},{spark_cfg['mssql_package']}"

    return (
        SparkSession.builder
        .master(spark_cfg["master"])
        .appName(app_name)
        .config("spark.jars.packages", packages)
        # JDBC writes timestamps in Java's time zone; the contract wants UTC.
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config(
            "spark.sql.shuffle.partitions",
            str(spark_cfg["shuffle_partitions"]),
        )
        .getOrCreate()
    )


def read_kafka(spark: SparkSession, topic: str) -> DataFrame:
    """Read a Kafka topic as a stream and return the raw key/value columns."""
    cfg = load_config()
    app_name = re.sub(r"[^a-z0-9]+", "-", spark.sparkContext.appName.lower())

    if "job-a" in app_name:
        group_id = "spark-job-a"
    elif "job-b" in app_name:
        group_id = "spark-job-b"
    else:
        raise ValueError(
            "Spark app name must identify job-a or job-b "
            "so the contract's consumer group can be selected."
        )

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            cfg["kafka"]["bootstrap_servers"],
        )
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("kafka.group.id", group_id)
        .load()
        .select("key", "value")
    )