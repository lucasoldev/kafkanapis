"""Prepare the configured Pi-hole and Public APIs topics without modifying existing topics."""

import sys
from time import monotonic, sleep

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from config import config
from src.pipeline_topics import TOPICS


def prepare_topics(admin, timeout=10, *, topics=TOPICS):
    if not topics or not all(topics) or len(topics) != len(set(topics)):
        raise ValueError("Topic names must be nonempty and distinct")
    deadline = monotonic() + timeout

    def remaining():
        seconds = deadline - monotonic()
        if seconds <= 0:
            raise TimeoutError(f"Topics not ready: {', '.join(pending)}")
        return seconds

    pending = topics
    metadata = admin.list_topics(timeout=remaining())
    missing = [
        NewTopic(t, num_partitions=1, replication_factor=1)
        for t in topics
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
        for topic in topics:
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


def main(topics=TOPICS):
    try:
        prepare_topics(
            AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP}), topics=topics
        )
    except (KafkaException, RuntimeError, TimeoutError, ValueError) as exc:
        sys.exit(f"Topic preparation failed: {exc}")
    print(f"Ready: {', '.join(topics)}")


if __name__ == "__main__":
    main()
