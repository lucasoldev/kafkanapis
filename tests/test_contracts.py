"""Offline checks. Run this file alone from the repository root."""

import json
from unittest.mock import Mock, patch

import pytest
from dotenv import dotenv_values


@pytest.fixture(scope="module")
def flows():
    with patch.dict("os.environ", dotenv_values(".env-example")):
        from src.consumers import (
            consumer_1_logs,
            consumer_2_api_logs,
            consumer_3_api_ideas,
        )
        from src.consumers import consumer_4_public_apis, consumer_5_faker
        from src.producers import producer_2_api_logs, producer_3_api_ideas
        from src.producers import producer_4_public_apis, producer_5_faker

        return [
            (None, consumer_1_logs),
            (producer_2_api_logs, consumer_2_api_logs),
            (producer_3_api_ideas, consumer_3_api_ideas),
            (producer_4_public_apis, consumer_4_public_apis),
            (producer_5_faker, consumer_5_faker),
        ]


def subscriptions(module):
    from src.consumers import processing

    with (
        patch.object(module, "TEST_MODE", True),
        patch.object(
            module if hasattr(module, "Consumer") else processing, "Consumer"
        ) as client,
    ):
        client.return_value.poll.side_effect = KeyboardInterrupt
        if hasattr(module, "consume_logs"):
            module.consume_logs()
        else:
            module.main()
        return client.return_value.subscribe.call_args.args[0]


def test_log_file_topic(flows):
    remote = dotenv_values("raspberry-files/.env-example")
    assert subscriptions(flows[0][1]) == [remote["PIHOLE_LOG_TOPIC"]]


@pytest.mark.parametrize("index, count", [(1, 3), (2, 5)])
def test_pihole_topics(flows, index, count, monkeypatch):
    producer, consumer = flows[index]
    client = Mock()
    client.produce.side_effect = lambda *args, callback, **kwargs: callback(
        None, Mock()
    )
    monkeypatch.setattr(producer, "get_sid", lambda: "synthetic")
    monkeypatch.setattr(producer.time, "sleep", Mock(side_effect=StopIteration))
    if index == 1:
        monkeypatch.setattr(producer, "get_logs", Mock(return_value={"log": [{}]}))
        run = producer.produce_logs
    else:
        monkeypatch.setattr(producer, "request", Mock(return_value={"ftl": {}}))
        monkeypatch.setattr(producer, "get_raspberry_uptime", lambda: "1 day")
        run = producer.produce_api_ideas
    with pytest.raises(StopIteration):
        run(client)
    sent = [call.args[0] for call in client.produce.call_args_list]
    assert len(set(sent)) == count
    assert sent == subscriptions(consumer)


def test_catalog_topic(flows):
    producer, consumer = flows[3]
    assert subscriptions(consumer) == [producer.KAFKA_TOPIC] == ["public-apis.results"]


def test_faker_contracts(flows):
    producer, consumer = flows[4]
    assert len(producer.PACKAGES) == 10
    assert set(subscriptions(consumer)) == {
        p["topic"] for p in producer.PACKAGES.values()
    }
    for name, package in producer.PACKAGES.items():
        event = json.loads(
            json.dumps(
                producer.generate_package(name),
                default=producer.convert_to_serializable,
            )
        )
        table, fields = consumer.PACKAGE_COLUMNS[package["topic"]]
        assert table == f"faker_{name}"
        conn = Mock()
        consumer.insert_data(
            conn, event, table, fields, consumer.event_key(event, None)
        )
        query, values = conn.cursor.return_value.execute.call_args.args
        assert f"INSERT INTO {table} (timestamp, {', '.join(fields)})" in query
        assert None not in values
        assert values[1:] == [event[key] for key in package["methods"]]


@pytest.mark.parametrize("index", [1, 2])
def test_session_id_stays_out_of_logs(flows, index, capsys):
    producer, _ = flows[index]
    sid = "synthetic-session-id"
    with patch.object(producer.requests, "post") as post:
        post.return_value.json.return_value = {"session": {"sid": sid}}
        assert producer.get_sid() == sid
    assert sid not in capsys.readouterr().out
