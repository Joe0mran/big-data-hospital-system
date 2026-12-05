"""
Read rejected hospital events from Kafka and count them by reject_reason.

Owner: M1
"""

import json
import sys
from collections import Counter
from pathlib import Path

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    TopicPartition,
)

# Add project root so the script works when executed from different folders.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import load_config, get_logger


REJECT_REASONS = (
    "MISSING_FIELD",
    "INVALID_EVENT_TYPE",
    "BAD_TIMESTAMP",
    "UNKNOWN_DEPARTMENT",
    "BAD_WAIT",
)

CONSUMER_GROUP_ID = "m1-rejected-reader"


def read_rejected(consumer, topic, logger):
    """Read all messages available at startup and count rejection reasons."""

    metadata = consumer.list_topics(topic=topic, timeout=10)
    topic_metadata = metadata.topics.get(topic)

    if topic_metadata is None:
        raise RuntimeError(f"Kafka topic not found: {topic}")

    if topic_metadata.error is not None:
        raise KafkaException(topic_metadata.error)

    partition_ids = sorted(topic_metadata.partitions)

    if not partition_ids:
        raise RuntimeError(f"No partitions found for topic: {topic}")

    start_offsets = {}
    end_offsets = {}
    assignments = []

    # Capture the available offset range for every partition.
    for partition_id in partition_ids:
        partition = TopicPartition(topic, partition_id)

        low, high = consumer.get_watermark_offsets(
            partition,
            timeout=10,
            cached=False,
        )

        start_offsets[partition_id] = low
        end_offsets[partition_id] = high

        assignments.append(
            TopicPartition(topic, partition_id, low)
        )

    # Read explicitly from the beginning of the available data.
    consumer.assign(assignments)

    positions = dict(start_offsets)

    counts = Counter({reason: 0 for reason in REJECT_REASONS})
    unknown_reasons = Counter()
    malformed_messages = 0

    while any(
        positions[p] < end_offsets[p]
        for p in partition_ids
    ):
        message = consumer.poll(timeout=1.0)

        if message is None:
            continue

        if message.error():
            if message.error().code() == KafkaError._PARTITION_EOF:
                continue

            raise KafkaException(message.error())

        partition_id = message.partition()
        offset = message.offset()

        # Count only messages available when this run started.
        if offset < end_offsets[partition_id]:
            try:
                event = json.loads(message.value().decode("utf-8"))

                if not isinstance(event, dict):
                    raise ValueError("Message must contain a JSON object")

            except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                malformed_messages += 1

                logger.warning(
                    "Invalid rejected message in partition %s, offset %s",
                    partition_id,
                    offset,
                )

            else:
                reason = event.get("reject_reason")

                # Accept only known string rejection reasons.
                if isinstance(reason, str) and reason in counts:
                    counts[reason] += 1
                else:
                    unknown_reasons[str(reason)] += 1

                    logger.warning(
                        "Unexpected reject_reason: %s",
                        reason,
                    )

        positions[partition_id] = max(
            positions[partition_id],
            min(offset + 1, end_offsets[partition_id]),
        )

    return counts, unknown_reasons, malformed_messages


def main():
    logger = get_logger(__name__)
    consumer = None

    try:
        cfg = load_config()

        kafka_cfg = cfg["kafka"]
        topic = kafka_cfg["topics"]["rejected"]

        consumer = Consumer({
            "bootstrap.servers": kafka_cfg["bootstrap_servers"],
            "group.id": CONSUMER_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

        counts, unknown, malformed = read_rejected(
            consumer,
            topic,
            logger,
        )

        print(f"\nRejected Topic: {topic}")
        print("-" * 40)

        for reason in REJECT_REASONS:
            print(f"{reason}: {counts[reason]}")

        print("-" * 40)
        print(f"TOTAL_REJECTED: {sum(counts.values())}")
        print(f"UNKNOWN_REJECT_REASON: {sum(unknown.values())}")
        print(f"MALFORMED_MESSAGES: {malformed}")

        logger.info("Rejected messages reading completed.")

    except Exception:
        logger.exception("Failed to read rejected messages.")
        raise SystemExit(1)

    finally:
        if consumer is not None:
            consumer.close()


if __name__ == "__main__":
    main()