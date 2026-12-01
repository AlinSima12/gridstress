"""Send records and verify Kafka accepted them."""

import os
import sys
from pathlib import Path

from confluent_kafka import Producer


def send(topic, records):
    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "enable.idempotence": True,
        "message.timeout.ms": 10000,
    })
    metadata = producer.list_topics(timeout=10)
    if topic not in metadata.topics or metadata.topics[topic].error is not None:
        raise RuntimeError(f"Kafka topic is unavailable: {topic}")

    failure = None

    def delivered(error, _message):
        nonlocal failure
        if error is not None:
            failure = error

    count = 0
    for record in records:
        producer.produce(topic, record, on_delivery=delivered)
        count += 1
        producer.poll(0)
        if failure is not None:
            raise RuntimeError(f"Kafka delivery failed: {failure}")
    pending = producer.flush(15)
    if failure is not None or pending:
        raise RuntimeError(f"Kafka delivery failed: {failure or f'{pending} pending'}")
    print(f"Kafka acknowledged {count} readings.", flush=True)


if __name__ == "__main__":
    with Path(sys.argv[1]).open("rb") as records:
        send(os.environ["KAFKA_TOPIC"], records)
