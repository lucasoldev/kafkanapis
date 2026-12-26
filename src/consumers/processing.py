"""Shared transaction and offset handling for the external sources."""

import json
import time
from contextlib import closing
from uuid import UUID

import psycopg2
from confluent_kafka import Consumer, KafkaException

from config import config


def event_key(data, msg):
    """Only legacy messages without an ID use their Kafka position."""
    if "event_id" not in data:
        return f"kafka:{msg.topic()}:{msg.partition()}:{msg.offset()}"

    value = data["event_id"]
    if not isinstance(value, str):
        raise ValueError("event_id must be a UUID string")
    return f"uuid:{UUID(value)}"


def persist(conn, msg, data, handle):
    """The connection context commits on success and rolls back on failure."""
    key = event_key(data, msg)
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO processed_events (event_key) VALUES (%s)
            ON CONFLICT (event_key) DO NOTHING RETURNING event_key
            """,
            (key,),
        )
        if cur.fetchone() is None:
            print(f"Already processed: {key}")
        else:
            handle(cur, data, msg.topic())


def consume(topics, group, database, handle, preview, setup=None, delay=0.1):
    """A preview calls the same display logic without opening PostgreSQL."""
    settings = {
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": f"{group}-preview" if preview else group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
    }
    with closing(Consumer(settings)) as client:
        conn = None
        try:
            if not preview:
                conn = psycopg2.connect(
                    host="localhost",
                    port=config.POSTGRES_PORT,
                    dbname=database,
                    user=config.POSTGRES_USER,
                    password=config.POSTGRES_PASSWORD,
                    connect_timeout=5,
                )
                with conn, conn.cursor() as cur:
                    cur.execute(
                        "CREATE TABLE IF NOT EXISTS processed_events (event_key TEXT PRIMARY KEY)"
                    )
                    if setup:
                        setup(cur)
            client.subscribe(topics)
            print(f"Listening to topics: {topics}")
            while True:
                msg = client.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                data = json.loads(msg.value())
                if preview:
                    handle(None, data, msg.topic())
                else:
                    persist(conn, msg, data, handle)
                    for partition in client.commit(message=msg, asynchronous=False):
                        if partition.error:
                            raise KafkaException(partition.error)
                if delay:
                    time.sleep(delay)
        except KeyboardInterrupt:
            print("Consumer interrupted.")
        finally:
            if conn is not None:
                conn.close()
