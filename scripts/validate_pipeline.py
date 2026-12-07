"""
Validate the Hospital Bed Occupancy data pipeline.

Owner: M1

Checks:
- Raw Kafka topic counts
- Clean Kafka topic counts
- Rejected message counts
- SQL Server table row counts
- Raw-to-clean/rejected reconciliation
"""

import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    TopicPartition,
)
import pyodbc


PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import load_config, get_logger


SQL_TABLES = (
    "department_ref",
    "bed_occupancy_current",
    "wait_stats",
    "flow_by_hour",
    "alerts",
)

REJECT_REASONS = (
    "MISSING_FIELD",
    "INVALID_EVENT_TYPE",
    "BAD_TIMESTAMP",
    "UNKNOWN_DEPARTMENT",
    "BAD_WAIT",
)

SQL_ODBC_DRIVER = "ODBC Driver 18 for SQL Server"


def read_topic_snapshot(bootstrap_servers, topic, logger):
    """
    Count messages available in a Kafka topic at the start of the scan.

    Explicit partition assignments and offset boundaries are used.
    No consumer offsets are committed.
    """

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": "m1-pipeline-validator",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "earliest",
    })

    result = {
        "total": 0,
        "by_reason": Counter(),
        "by_stream": Counter(),
        "malformed": 0,
    }

    try:
        metadata = consumer.list_topics(topic=topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)

        if topic_metadata is None:
            raise RuntimeError(f"Kafka topic not found: {topic}")

        if topic_metadata.error is not None:
            raise KafkaException(topic_metadata.error)

        boundaries = {}
        assignments = []

        for partition_id in sorted(topic_metadata.partitions):
            partition = TopicPartition(topic, partition_id)

            low, high = consumer.get_watermark_offsets(
                partition,
                timeout=10,
                cached=False,
            )

            boundaries[partition_id] = (low, high)

            if low < high:
                assignments.append(
                    TopicPartition(topic, partition_id, low)
                )

        if not assignments:
            return result

        consumer.assign(assignments)

        positions = {
            partition: low
            for partition, (low, high) in boundaries.items()
        }

        last_activity = time.monotonic()

        while any(
            positions[p] < boundaries[p][1]
            for p in boundaries
        ):
            message = consumer.poll(timeout=1.0)

            if message is None:
                if time.monotonic() - last_activity > 120:
                    raise TimeoutError(
                        f"Timed out reading Kafka topic: {topic}"
                    )
                continue

            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    partition_id = message.partition()
                    high = boundaries[partition_id][1]

                    positions[partition_id] = max(
                        positions[partition_id],
                        min(message.offset(), high),
                    )
                    continue

                raise KafkaException(message.error())

            partition_id = message.partition()
            high = boundaries[partition_id][1]
            offset = message.offset()

            if offset < high:
                result["total"] += 1

                if topic.endswith(".rejected"):
                    try:
                        event = json.loads(
                            message.value().decode("utf-8")
                        )

                        if not isinstance(event, dict):
                            raise ValueError(
                                "Rejected message must be a JSON object"
                            )

                        reason = event.get("reject_reason")
                        stream = event.get("reject_stream")

                        # Count only valid string rejection reasons.
                        if isinstance(reason, str) and reason:
                            result["by_reason"][reason] += 1
                        else:
                            logger.warning(
                                "Missing or invalid reject_reason: "
                                "partition=%s offset=%s",
                                partition_id,
                                offset,
                            )

                        # Count only the two supported reject streams.
                        if isinstance(stream, str) and stream in (
                            "patient_flow",
                            "wait_times",
                        ):
                            result["by_stream"][stream] += 1
                        else:
                            logger.warning(
                                "Missing or invalid reject_stream: "
                                "partition=%s offset=%s",
                                partition_id,
                                offset,
                            )

                    except (
                        UnicodeDecodeError,
                        json.JSONDecodeError,
                        ValueError,
                    ):
                        result["malformed"] += 1

                        logger.warning(
                            "Malformed rejected message: "
                            "partition=%s offset=%s",
                            partition_id,
                            offset,
                        )

            positions[partition_id] = max(
                positions[partition_id],
                min(offset + 1, high),
            )

            last_activity = time.monotonic()

        return result

    finally:
        consumer.close()


def odbc_value(value):
    """Safely brace an ODBC connection-string value."""

    return "{" + str(value).replace("}", "}}") + "}"


def connect_sql_server(sql_config):
    """Connect to SQL Server using shared settings and an environment password."""

    if SQL_ODBC_DRIVER not in pyodbc.drivers():
        raise RuntimeError(
            f"{SQL_ODBC_DRIVER} is not installed."
        )

    password_env = sql_config["password_env"]
    password = os.environ.get(password_env)

    if not password:
        raise RuntimeError(
            f"Set the environment variable {password_env}."
        )

    encrypt = (
        "yes"
        if str(sql_config["encrypt"]).lower() == "true"
        else "no"
    )

    trust_certificate = (
        "yes"
        if str(sql_config["trust_server_certificate"]).lower() == "true"
        else "no"
    )

    server = f"tcp:{sql_config['host']},{sql_config['port']}"

    connection_string = (
        f"DRIVER={odbc_value(SQL_ODBC_DRIVER)};"
        f"SERVER={odbc_value(server)};"
        f"DATABASE={odbc_value(sql_config['database'])};"
        f"UID={odbc_value(sql_config['user'])};"
        f"PWD={odbc_value(password)};"
        f"Encrypt={encrypt};"
        f"TrustServerCertificate={trust_certificate};"
        "Connection Timeout=10;"
    )

    return pyodbc.connect(connection_string, timeout=10)


def count_sql_rows(sql_config):
    """Return row counts for the SQL tables defined in the Team Contract."""

    connection = connect_sql_server(sql_config)
    cursor = connection.cursor()

    counts = {}

    try:
        for table in SQL_TABLES:
            query = f"SELECT COUNT_BIG(*) FROM dbo.[{table}]"

            cursor.execute(query)
            result = cursor.fetchone()

            counts[table] = int(result[0])

    finally:
        cursor.close()
        connection.close()

    return counts


def print_report(kafka_counts, rejected_stats, sql_counts):
    """Print a readable report of pipeline counts."""

    raw_patient = kafka_counts["raw_patient_flow"]["total"]
    raw_wait = kafka_counts["raw_wait_times"]["total"]

    clean_patient = kafka_counts["clean_patient_flow"]["total"]
    clean_wait = kafka_counts["clean_wait_times"]["total"]

    rejected_total = rejected_stats["total"]

    raw_total = raw_patient + raw_wait
    clean_total = clean_patient + clean_wait

    print("\n" + "=" * 65)
    print("HOSPITAL BED OCCUPANCY - PIPELINE VALIDATION")
    print("=" * 65)

    print("\nKAFKA MESSAGE COUNTS")
    print("-" * 65)
    print(f"{'Stage':<40}{'Messages':>15}")
    print("-" * 65)

    rows = [
        ("Total raw messages (observed)", raw_total),
        ("Raw patient_flow", raw_patient),
        ("Raw wait_times", raw_wait),
        ("Clean patient_flow", clean_patient),
        ("Clean wait_times", clean_wait),
        ("Total clean messages", clean_total),
        ("Total rejected messages", rejected_total),
    ]

    for name, count in rows:
        print(f"{name:<40}{count:>15,}")

    print("\nREJECTED MESSAGES BY REASON")
    print("-" * 65)

    for reason in REJECT_REASONS:
        count = rejected_stats["by_reason"][reason]
        print(f"{reason:<40}{count:>15,}")

    print("\nREJECTED MESSAGES BY STREAM")
    print("-" * 65)

    for stream in ("patient_flow", "wait_times"):
        count = rejected_stats["by_stream"][stream]
        print(f"{stream:<40}{count:>15,}")

    print(
        f"{'Malformed rejected messages':<40}"
        f"{rejected_stats['malformed']:>15,}"
    )

    print("\nSQL SERVER ROW COUNTS")
    print("-" * 65)

    if sql_counts is None:
        print("SQL Server counts are unavailable.")

    else:
        for table, count in sql_counts.items():
            print(f"{table:<40}{count:>15,}")

    print("=" * 65)


def validate_reconciliation(kafka_counts, rejected_stats):
    """
    Compare raw events with their clean and rejected outputs.

    Strict equality is used until M2 provides the exact
    injected-bad count required by the Team Contract.
    """

    streams = (
        ("patient_flow", "raw_patient_flow", "clean_patient_flow"),
        ("wait_times", "raw_wait_times", "clean_wait_times"),
    )

    all_passed = True

    print("\nPIPELINE RECONCILIATION")
    print("-" * 80)

    for stream, raw_name, clean_name in streams:
        raw_count = kafka_counts[raw_name]["total"]
        clean_count = kafka_counts[clean_name]["total"]

        rejected_count = rejected_stats["by_stream"][stream]

        accounted_count = clean_count + rejected_count
        difference = abs(raw_count - accounted_count)

        passed = difference == 0
        status = "PASS" if passed else "FAIL"

        print(
            f"{stream:<18} "
            f"Raw={raw_count:,} "
            f"Clean={clean_count:,} "
            f"Rejected={rejected_count:,} "
            f"Difference={difference:,} "
            f"[{status}]"
        )

        if not passed:
            all_passed = False

    print("-" * 80)
    print(
        "Note: Strict equality is temporary. "
        "The exact M2 injected-bad count is still required."
    )

    return all_passed


def main():
    logger = get_logger(__name__)

    try:
        cfg = load_config()

        kafka_config = cfg["kafka"]
        topics = kafka_config["topics"]
        bootstrap_servers = kafka_config["bootstrap_servers"]

        logger.info("Starting pipeline validation.")

        topic_names = {
            "raw_patient_flow": topics["raw_patient_flow"],
            "raw_wait_times": topics["raw_wait_times"],
            "clean_patient_flow": topics["clean_patient_flow"],
            "clean_wait_times": topics["clean_wait_times"],
        }

        kafka_counts = {}

        for name, topic in topic_names.items():
            logger.info("Counting Kafka topic: %s", topic)

            kafka_counts[name] = read_topic_snapshot(
                bootstrap_servers,
                topic,
                logger,
            )

        rejected_topic = topics["rejected"]

        logger.info("Reading rejected topic: %s", rejected_topic)

        rejected_stats = read_topic_snapshot(
            bootstrap_servers,
            rejected_topic,
            logger,
        )

        sql_counts = None
        sql_error = None

        try:
            logger.info("Checking SQL Server row counts.")

            sql_counts = count_sql_rows(cfg["sqlserver"])

        except Exception as exc:
            sql_error = str(exc)
            logger.error(
                "SQL Server validation unavailable: %s",
                sql_error,
            )

        print_report(
            kafka_counts,
            rejected_stats,
            sql_counts,
        )

        reconciliation_passed = validate_reconciliation(
            kafka_counts,
            rejected_stats,
        )

        if sql_error:
            print("\nSQL SERVER STATUS: UNAVAILABLE")
            logger.error("SQL Server check was not completed.")
            return 1

        if not reconciliation_passed:
            logger.error(
                "Pipeline reconciliation detected differences."
            )
            return 1

        logger.info("Pipeline validation completed.")
        return 0

    except Exception:
        logger.exception("Pipeline validation failed.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())