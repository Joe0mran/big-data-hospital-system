
"""
Kafka producer for hospital patient-flow and wait-time events.

Owner: M1
Input interface: simulator.stream_events(start, end, seconds_per_day)
"""

import argparse
import json
import sys
from collections import Counter
from datetime import date
from pathlib import Path

from confluent_kafka import Producer

# Make the project root available when this script runs from kafka/.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import load_config, get_logger


def parse_args():
    parser = argparse.ArgumentParser(
        description="Publish hospital events to Kafka."
    )

    parser.add_argument("--start", required=True, help="Replay start date: YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="Replay end date: YYYY-MM-DD")
    parser.add_argument(
        "--seconds-per-day",
        type=float,
        required=True,
        help="Real seconds used to replay one simulated day.",
    )

    args = parser.parse_args()

    try:
        start_date = date.fromisoformat(args.start)
        end_date = date.fromisoformat(args.end)
    except ValueError as exc:
        parser.error(f"Dates must use YYYY-MM-DD format: {exc}")

    if end_date < start_date:
        parser.error("--end must not be earlier than --start")

    if args.seconds_per_day <= 0:
        parser.error("--seconds-per-day must be greater than zero")

    return args


def load_event_stream():
    """
    Load the shared M2 interface.

    M2 must expose stream_events from the simulator package.
    """
    try:
        from simulator import stream_events
    except ImportError as exc:
        raise RuntimeError(
            "M2 interface is not available. "
            "Expose stream_events(start, end, seconds_per_day) "
            "from simulator/__init__.py according to the Team Contract."
        ) from exc

    if not callable(stream_events):
        raise RuntimeError("simulator.stream_events must be callable")

    return stream_events


def validate_event(event, allowed_topics):
    """Check the agreed event envelope without cleaning its raw values."""

    if not isinstance(event, tuple) or len(event) != 3:
        raise ValueError(
            "Each event must be a tuple: (topic, key, value)"
        )

    topic, key, value = event

    if not isinstance(topic, str) or topic not in allowed_topics:
        raise ValueError(f"Unexpected raw Kafka topic: {topic!r}")

    if not isinstance(key, str):
        raise ValueError("The Kafka message key must be a string")

    if not isinstance(value, dict):
        raise ValueError("The Kafka message value must be a JSON object")

    # The contract requires a flat JSON object, without arrays or nesting.
    if any(isinstance(item, (dict, list, tuple)) for item in value.values()):
        raise ValueError("Nested objects and arrays are not allowed")

    # The raw message key must be the original patient_id.
    patient_id = value.get("patient_id", "")
    expected_key = patient_id if isinstance(patient_id, str) else ""

    if key != expected_key:
        raise ValueError(
            "Message key must match the raw patient_id field"
        )

    return topic, key, value


def main():
    args = parse_args()
    logger = get_logger(__name__)

    cfg = load_config()
    kafka_cfg = cfg["kafka"]
    topics = kafka_cfg["topics"]

    allowed_topics = {
        topics["raw_patient_flow"],
        topics["raw_wait_times"],
    }

    stream_events = load_event_stream()

    producer = Producer({
        "bootstrap.servers": kafka_cfg["bootstrap_servers"],
        "client.id": "hospital-m1-producer",
        "enable.idempotence": True,
    })

    delivery_stats = Counter()
    topic_stats = Counter()

    def delivery_report(error, message):
        if error is not None:
            delivery_stats["failed"] += 1
            logger.error(
                "Delivery failed: topic=%s partition=%s error=%s",
                message.topic(),
                message.partition(),
                error,
            )
        else:
            delivery_stats["delivered"] += 1
            logger.debug(
                "Delivered: topic=%s partition=%s offset=%s",
                message.topic(),
                message.partition(),
                message.offset(),
            )

    logger.info(
        "Starting replay: %s to %s, seconds_per_day=%s",
        args.start,
        args.end,
        args.seconds_per_day,
    )

    queued = 0

    try:
        events = stream_events(
            args.start,
            args.end,
            args.seconds_per_day,
        )

        for event in events:
            topic, key, value = validate_event(
                event,
                allowed_topics,
            )

            # Serialize the original event without modifying its fields.
            message_value = json.dumps(
                value,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")

            message_key = key.encode("utf-8")

            producer.produce(
                topic=topic,
                key=message_key,
                value=message_value,
                on_delivery=delivery_report,
            )

            queued += 1
            topic_stats[topic] += 1

            # Allow delivery callbacks and serve the producer queue.
            producer.poll(0)

    except BufferError:
        logger.exception("Kafka producer queue is full")
        raise

    except Exception:
        logger.exception("Producer stopped because an event could not be sent")
        raise

    finally:
        remaining = producer.flush(30)

        if remaining:
            logger.error(
                "%s message(s) remained undelivered after flush",
                remaining,
            )

    logger.info("Replay finished.")
    logger.info("Messages queued: %s", queued)
    logger.info("Messages delivered: %s", delivery_stats["delivered"])
    logger.info("Delivery failures: %s", delivery_stats["failed"])

    for topic, count in sorted(topic_stats.items()):
        logger.info("Messages sent to %s: %s", topic, count)

    if remaining or delivery_stats["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
