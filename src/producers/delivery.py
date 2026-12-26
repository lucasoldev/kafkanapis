"""Bounded delivery for the local Pi-hole and public API producers."""

import json
import sys
from contextlib import contextmanager
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import Producer

from config import config


@contextmanager
def producer_session(preview):
    if preview:
        yield None
        return

    producer = Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "allow.auto.create.topics": False,
            "delivery.timeout.ms": 10000,
            "request.timeout.ms": 3000,
        }
    )
    try:
        yield producer
    finally:
        try:
            # Keep waits in Python so Ctrl+C can interrupt a broker outage.
            deadline = monotonic() + 2
            pending = producer.flush(0)
            while pending and monotonic() < deadline:
                sleep(0.05)
                pending = producer.flush(0)
            if pending:
                print(f"Unconfirmed messages at shutdown: {pending}", file=sys.stderr)
                producer.purge()
                producer.poll(0)
                if isinstance(sys.exc_info()[1], KeyboardInterrupt):
                    raise SystemExit(1)
        finally:
            producer.close()


def publish_batch(producer, topic, records):
    """Return only after every (Kafka key, payload) pair has been acknowledged."""
    pending = 0
    failures = []

    def report(error, message):
        nonlocal pending
        pending -= 1
        if error is not None:
            failures.append(error)
            print(f"Delivery failed for {topic}: {error}", file=sys.stderr)

    for key, payload in records:
        event = dict(payload, event_id=str(uuid4()))
        pending += 1
        producer.produce(topic, key=key, value=json.dumps(event), callback=report)
        producer.poll(0)
        if failures:
            break

    deadline = monotonic() + 11
    while pending and not failures:
        if monotonic() >= deadline:
            raise TimeoutError(f"{topic}: {pending} unconfirmed messages")
        sleep(0.05)
        producer.poll(0)
    if failures:
        raise RuntimeError(f"{topic}: {failures[0]}")
