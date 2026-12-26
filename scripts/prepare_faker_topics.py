"""Prepare the ten Faker topics independently of the other pipelines."""

from scripts.prepare_pipeline_topics import (
    main,
    prepare_topics as prepare_configured_topics,
)
from src.faker_topics import TOPICS


def prepare_topics(admin, timeout=10):
    return prepare_configured_topics(admin, timeout, topics=TOPICS)


if __name__ == "__main__":
    main(TOPICS)
