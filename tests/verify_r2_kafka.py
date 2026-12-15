"""Read fresh R2 Kafka messages without creating topics or committing offsets."""

import argparse
from collections import Counter
import os
import time
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition
from streaming.validation import lire_horodatage, valider


def verify(bootstrap: str, duration: float) -> None:
    topic = "environment.raw"
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"ecostream-r2-verify-{uuid4()}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "auto.offset.reset": "error",
    })
    counts = Counter()
    failures = Counter()
    event_ids = set()
    try:
        metadata = consumer.list_topics(timeout=10)
        advertised = [f"{broker.host}:{broker.port}" for broker in metadata.brokers.values()]
        print("Kafka announced:", ", ".join(advertised), flush=True)
        partitions = metadata.topics[topic].partitions
        positions = [
            TopicPartition(topic, number, consumer.get_watermark_offsets(
                TopicPartition(topic, number), timeout=5
            )[1])
            for number in partitions
        ]
        consumer.assign(positions)
        deadline = time.monotonic() + duration
        while time.monotonic() < deadline:
            event = consumer.poll(0.5)
            if event is None:
                continue
            if event.error():
                failures[event.error().name()] += 1
                continue
            key = (event.key() or b"").decode("utf-8", errors="replace")
            row, error = valider(event.value(), key)
            if error:
                failures[error] += 1
                continue
            header = dict(event.headers() or []).get("ingestion_ts_utc")
            if not header or lire_horodatage(header.decode("utf-8", errors="replace")) is None:
                failures["missing_or_invalid_ingestion_timestamp"] += 1
            if row["event_id"] in event_ids:
                failures["repeated_event_id"] += 1
            event_ids.add(row["event_id"])
            counts[row["station_id"]] += 1
    finally:
        consumer.close()
    print("R4 accepted by station:", dict(counts))
    print("Failures:", dict(failures))
    if set(counts) != {"station01", "station02"} or failures:
        raise SystemExit("Expected fresh, valid station01 and station02 messages only.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"))
    parser.add_argument("--duration", default=15, type=float)
    options = parser.parse_args()
    if not options.bootstrap or options.duration <= 0:
        parser.error("Provide a Kafka endpoint and a positive observation duration.")
    verify(options.bootstrap, options.duration)
