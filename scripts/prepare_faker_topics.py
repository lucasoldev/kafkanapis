"""Prepare the Faker topics without modifying existing topics."""

import sys
from time import monotonic, sleep

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from config import config
from src.faker_topics import TOPICS


def prepare_topics(admin, timeout=10):
    deadline = monotonic() + timeout

    def remaining():
        seconds = deadline - monotonic()
        if seconds <= 0:
            raise TimeoutError(f"Topics not ready: {', '.join(pending)}")
        return seconds

    pending = TOPICS
    metadata = admin.list_topics(timeout=remaining())
    missing = [
        NewTopic(t, num_partitions=1, replication_factor=1)
        for t in TOPICS
        if t not in metadata.topics
    ]
    if missing:
        futures = admin.create_topics(missing, request_timeout=remaining())
        errors = []
        for topic, future in futures.items():
            try:
                future.result(timeout=remaining())
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    errors.append(f"{topic}: {exc}")
            except TimeoutError as exc:
                raise TimeoutError(f"Creation timed out for {topic}") from exc
        if errors:
            raise RuntimeError("\n".join(errors))

    while True:
        metadata = admin.list_topics(timeout=remaining())
        pending = []
        for topic in TOPICS:
            info = metadata.topics.get(topic)
            if (
                not info
                or info.error
                or not info.partitions
                or any(p.error or p.leader < 0 for p in info.partitions.values())
            ):
                pending.append(topic)
        if not pending:
            return
        sleep(min(0.2, remaining()))


if __name__ == "__main__":
    try:
        prepare_topics(AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP}))
    except (KafkaException, RuntimeError, TimeoutError, ValueError) as exc:
        sys.exit(f"Faker topic preparation failed: {exc}")
    print(f"Ready: {', '.join(TOPICS)}")
