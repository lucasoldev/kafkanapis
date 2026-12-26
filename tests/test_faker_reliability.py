"""Offline checks for Faker setup, delivery and restart boundaries."""

import json
from unittest.mock import Mock, patch

import pytest
from confluent_kafka import KafkaError, KafkaException

from dotenv import dotenv_values

# config.py reads environment variables once, when first imported.
with patch.dict("os.environ", dotenv_values(".env-example")):
    from scripts.prepare_faker_topics import prepare_topics
    from src.consumers import consumer_5_faker as reader
    from src.faker_topics import TOPICS
    from src.producers import producer_5_faker as writer


def test_setup_only_creates_missing_topics_and_accepts_races():
    admin = Mock()
    ready = Mock(error=None, partitions={0: Mock(error=None, leader=1)})
    topics = dict.fromkeys(TOPICS, ready)
    initial = topics.copy()
    missing = TOPICS[0]
    del initial[missing]
    initial["fake_data_person"] = ready
    admin.list_topics.side_effect = [
        Mock(topics=t) for t in (initial, topics, topics, topics)
    ]
    future = Mock()
    future.result.side_effect = KafkaException(
        KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)
    )
    admin.create_topics.return_value = {missing: future}
    prepare_topics(admin)
    prepare_topics(admin)
    assert admin.create_topics.call_count == 1
    assert [t.topic for t in admin.create_topics.call_args.args[0]] == [missing]


def test_setup_reports_creation_failure():
    admin = Mock()
    admin.list_topics.return_value.topics = dict.fromkeys(TOPICS[1:])
    future = Mock()
    future.result.side_effect = KafkaException(
        KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED)
    )
    admin.create_topics.return_value = {TOPICS[0]: future}
    with pytest.raises(RuntimeError, match=TOPICS[0]):
        prepare_topics(admin)


def test_setup_rejects_unavailable_leader():
    admin = Mock()
    admin.list_topics.return_value.topics = dict.fromkeys(
        TOPICS, Mock(error=None, partitions={0: Mock(error=None, leader=-1)})
    )
    with pytest.raises(TimeoutError, match=TOPICS[0]):
        prepare_topics(admin, timeout=0.01)


@pytest.fixture
def clients(monkeypatch):
    kafka = Mock()
    db = Mock()
    monkeypatch.setattr(reader, "TEST_MODE", False)
    monkeypatch.setattr(reader, "Consumer", Mock(return_value=kafka))
    monkeypatch.setattr(reader, "connect_db", Mock(return_value=db))
    monkeypatch.setattr(reader, "ensure_tables", Mock())
    message = Mock()
    message.error.return_value = None
    message.topic.return_value = "fake-data.person"
    message.value.return_value = b'{"name": "A"}'
    kafka.poll.side_effect = [message, KeyboardInterrupt]
    kafka.commit.return_value = [Mock(error=None)]
    yield kafka, db, message
    kafka.close.assert_called_once()


def test_sql_before_offset(clients):
    kafka, db, message = clients
    calls = Mock()
    calls.attach_mock(db.commit, "sql")
    calls.attach_mock(kafka.commit, "offset")
    reader.main()
    assert [c[0] for c in calls.mock_calls] == ["sql", "offset"]
    kafka.commit.assert_called_once_with(message=message, asynchronous=False)
    conf = reader.Consumer.call_args.args[0]
    assert conf["group.id"] == "faker-consumer-group"
    assert not conf["enable.auto.commit"] and not conf["enable.auto.offset.store"]


@pytest.mark.parametrize("stage", ["setup", "sql", "offset"])
def test_failure_stops_processing(clients, stage):
    kafka, db, _ = clients
    if stage == "setup":
        reader.ensure_tables.side_effect = RuntimeError()
    elif stage == "sql":
        db.commit.side_effect = RuntimeError()
    else:
        kafka.commit.return_value = [Mock(error=KafkaError(KafkaError._TIMED_OUT))]
    with pytest.raises((RuntimeError, KafkaException)):
        reader.main()
    assert kafka.poll.call_count <= 1
    if stage != "offset":
        kafka.commit.assert_not_called()
    db.close.assert_called_once()


def test_preview_does_not_commit(clients, monkeypatch):
    kafka, _, _ = clients
    monkeypatch.setattr(reader, "TEST_MODE", True)
    reader.main()
    assert reader.Consumer.call_args.args[0]["group.id"] == "faker-preview"
    reader.connect_db.assert_not_called()
    kafka.commit.assert_not_called()


@pytest.mark.parametrize("failure", ["full", "delivery", "pending"])
def test_failed_delivery_is_visible(failure, capsys):
    with patch.object(writer, "Producer") as factory:
        client = factory.return_value
        client.flush.return_value = 0
        if failure == "full":
            client.produce.side_effect = BufferError("full")
        elif failure == "delivery":

            def fail(*args, callback, **kwargs):
                callback("timeout", Mock())

            client.produce.side_effect = fail
        else:
            client.poll.side_effect = [KeyboardInterrupt, None]
            client.flush.return_value = 1
        assert writer.produce_fake_data() == 1
        assert capsys.readouterr().err
        client.flush.assert_called_once_with(2)
        client.close.assert_called_once()


def test_event_identity_survives_republication():
    first = writer.generate_package("person")
    second = writer.generate_package("person")
    assert first["event_id"] != second["event_id"]
    key = reader.event_key(first, None)
    assert key == f"uuid:{first['event_id']}"
    assert reader.event_key({"event_id": first["event_id"].upper()}, None) == key


def test_legacy_identity_uses_kafka_position():
    msg = Mock()
    msg.topic.return_value = "fake-data.person"
    msg.partition.return_value = 2
    msg.offset.return_value = 9
    assert reader.event_key({}, msg) == "kafka:fake-data.person:2:9"
    msg.offset.return_value = 10
    assert reader.event_key({}, msg) == "kafka:fake-data.person:2:10"


@pytest.mark.parametrize("value", [None, "", 42, "not-a-uuid"])
def test_invalid_id_never_falls_back_to_position(clients, value):
    kafka, db, msg = clients
    msg.value.return_value = json.dumps({"event_id": value}).encode()
    with pytest.raises(ValueError):
        reader.main()
    db.cursor.assert_not_called()
    kafka.commit.assert_not_called()


def test_duplicate_commits_offset_without_another_insert(clients):
    kafka, db, msg = clients
    cursor = db.cursor.return_value
    cursor.fetchone.return_value = None
    reader.main()
    cursor.execute.assert_called_once()
    sql, _ = cursor.execute.call_args.args
    assert "ON CONFLICT (event_key) DO NOTHING" in sql
    db.commit.assert_called_once()
    kafka.commit.assert_called_once_with(message=msg, asynchronous=False)


def test_insert_failure_rolls_back_key_and_leaves_offset_pending(clients):
    kafka, db, _ = clients
    cursor = db.cursor.return_value
    cursor.execute.side_effect = [None, RuntimeError("business insert failed")]
    with pytest.raises(RuntimeError, match="business insert failed"):
        reader.main()
    assert "faker_processed_events" in cursor.execute.call_args_list[0].args[0]
    assert "faker_person" in cursor.execute.call_args_list[1].args[0]
    db.rollback.assert_called_once()
    db.commit.assert_not_called()
    kafka.commit.assert_not_called()
    cursor.close.assert_called_once()
