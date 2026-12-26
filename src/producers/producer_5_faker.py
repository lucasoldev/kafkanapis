import sys
import json
import time
import random
from decimal import Decimal
from uuid import uuid4
from datetime import date, datetime
from faker import Faker
from confluent_kafka import KafkaException, Producer
from src.faker_topics import PACKAGES
from config import config

KAFKA_BOOTSTRAP = config.KAFKA_BOOTSTRAP

TEST_MODE = "--test" in sys.argv
if TEST_MODE:
    print("🧪 Running in TEST MODE - no messages will be sent to Kafka")
    print("=" * 60)

SHOW_SENT_MESSAGES = True

fake = Faker("pt_BR")


def convert_to_serializable(obj):
    """Convert Faker values to JSON-compatible types."""
    if hasattr(obj, "to_dict"):
        return obj.to_dict()
    if hasattr(obj, "__dict__"):
        return obj.__dict__
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, date):
        return obj.isoformat()
    return str(obj)


def generate_package(package_name):
    """Generate every field in the selected package."""
    package = PACKAGES[package_name]
    data = {"event_id": str(uuid4())}
    for method in package["methods"]:
        try:
            generator = getattr(fake, method)
            data[method] = generator()
        except Exception:
            data[method] = None
    return data


def produce_fake_data():
    """Publish one package every five seconds and service delivery callbacks."""
    failed = False

    def delivery_report(err, msg):
        nonlocal failed
        if err is not None:
            failed = True
            print(f"Delivery failed for {msg.topic()}: {err}", file=sys.stderr)
        elif SHOW_SENT_MESSAGES:
            print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    producer = None
    try:
        if not TEST_MODE:
            producer = Producer(
                {
                    "bootstrap.servers": KAFKA_BOOTSTRAP,
                    "allow.auto.create.topics": False,
                    "delivery.timeout.ms": 10000,
                    "request.timeout.ms": 3000,
                }
            )
        while not failed:
            package_name = random.choice(list(PACKAGES))
            topic = PACKAGES[package_name]["topic"]
            data = generate_package(package_name)
            data.update(package=package_name, timestamp=time.time())
            if SHOW_SENT_MESSAGES:
                print(f"Package {package_name} for {topic}:")
                print(json.dumps(data, default=convert_to_serializable, indent=2)[:200])
            if TEST_MODE:
                time.sleep(5)
                continue

            producer.produce(
                topic,
                value=json.dumps(data, default=convert_to_serializable),
                key=package_name,
                callback=delivery_report,
            )
            next_send = time.monotonic() + 5
            while not failed and (delay := next_send - time.monotonic()) > 0:
                producer.poll(min(0.2, delay))
    except KeyboardInterrupt:
        print("Producer interrupted.")
    except (BufferError, KafkaException) as exc:
        failed = True
        print(f"Publish failed: {exc}", file=sys.stderr)
    finally:
        if producer is not None:
            try:
                pending = producer.flush(2)
                if pending:
                    failed = True
                    print(
                        f"Unconfirmed messages at shutdown: {pending}", file=sys.stderr
                    )
                    producer.purge()
                    producer.poll(0)
            finally:
                producer.close()
    return int(failed)


if __name__ == "__main__":
    sys.exit(produce_fake_data())
