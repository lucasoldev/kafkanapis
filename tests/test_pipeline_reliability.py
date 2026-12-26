"""Offline checks for the four external pipelines."""

import json
import runpy
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch
from uuid import UUID

import pytest
from dotenv import dotenv_values

with patch.dict("os.environ", dotenv_values(".env-example")):
    from src.consumers import processing, consumer_3_api_ideas as ideas
    from src.producers import producer_2_api_logs as logs, delivery
    from src.pipeline_topics import TOPICS, IDEA_TOPICS, LOG_TOPICS


def test_topic_inventory():
    assert len(set(TOPICS)) == len(TOPICS) == 10
    assert (
        TOPICS[0] == dotenv_values("raspberry-files/.env-example")["PIHOLE_LOG_TOPIC"]
    )
    assert set(ideas.INSERTS) == set(IDEA_TOPICS.values())
    assert set(LOG_TOPICS.values()) <= set(TOPICS)


@pytest.mark.parametrize("outcome", ["ok", "full", "failed", "timeout"])
def test_page_cursor_waits_for_all_reports(outcome):
    client = Mock()
    endpoint = "/logs/ftl"
    positions = {endpoint: 10}
    page = {"log": [{"timestamp": 5}, {"timestamp": 5}], "nextID": 12}
    callbacks = []

    def enqueue(*args, callback, **kwargs):
        if outcome == "full":
            raise BufferError("full")
        callbacks.append(callback)

    def poll(timeout):
        assert positions[endpoint] == 10
        if client.produce.call_count == 2 and outcome != "timeout":
            callbacks.pop(0)(
                "failed" if outcome == "failed" and not callbacks else None, Mock()
            )

    client.produce.side_effect = enqueue
    client.poll.side_effect = poll
    if outcome != "ok":
        with (
            patch.object(delivery, "monotonic", side_effect=[0, 1, 2, 15]),
            pytest.raises(
                {"failed": RuntimeError, "full": BufferError, "timeout": TimeoutError}[
                    outcome
                ]
            ),
        ):
            logs.publish_page(client, endpoint, page, positions)
        assert positions[endpoint] == 10
        return
    logs.publish_page(client, endpoint, page, positions)
    assert not callbacks and positions[endpoint] == 12
    events = [
        json.loads(call.kwargs["value"]) for call in client.produce.call_args_list
    ]
    assert len({UUID(event["event_id"]) for event in events}) == 2


@pytest.mark.parametrize("case", ["ok", "duplicate", "sql", "offset", "preview"])
def test_commit_boundary(case):
    db = MagicMock()
    cur = db.cursor.return_value.__enter__.return_value
    client = Mock()
    msg = Mock()
    msg.error.return_value = None
    msg.topic.return_value = IDEA_TOPICS["top_clients"]
    msg.value.return_value = b'{"clients":[{"count":1},{"count":2}]}'
    client.poll.side_effect = [msg, KeyboardInterrupt]
    client.commit.return_value = [Mock(error=None)]
    if case == "duplicate":
        cur.fetchone.return_value = None
    if case == "sql":
        # Table setup, claim, first row, then failure on the second row.
        cur.execute.side_effect = [None, None, None, ValueError("second row")]
    if case == "offset":
        client.commit.side_effect = ValueError("offset")

    def run():
        processing.consume(
            list(ideas.INSERTS),
            "normal",
            "test",
            ideas.handle,
            case == "preview",
            delay=0,
        )

    with (
        patch.object(processing, "Consumer", return_value=client) as factory,
        patch.object(processing.psycopg2, "connect", return_value=db) as connect,
    ):
        if case in ("sql", "offset"):
            with pytest.raises(ValueError):
                run()
            assert client.poll.call_count == 1
        else:
            run()
    conf = factory.call_args.args[0]
    assert not conf["enable.auto.commit"] and not conf["enable.auto.offset.store"]
    client.close.assert_called_once()
    if case == "preview":
        connect.assert_not_called()
        client.commit.assert_not_called()
        assert conf["group.id"] == "normal-preview"
        return
    db.close.assert_called_once()
    assert db.__exit__.call_args.args[0] is (ValueError if case == "sql" else None)
    assert cur.execute.call_count == (2 if case == "duplicate" else 4)
    if case == "sql":
        client.commit.assert_not_called()
    else:
        client.commit.assert_called_once_with(message=msg, asynchronous=False)


def test_file_producer_closes_tail_on_delivery_failure():
    kafka = Mock()
    client = kafka.KafkaProducer.return_value
    client.send.return_value.get.side_effect = TimeoutError("unconfirmed")
    config = SimpleNamespace(
        PIHOLE_LOG_TOPIC=TOPICS[0],
        PIHOLE_LOG_PATH="synthetic",
        KAFKA_BOOTSTRAP="unused",
    )
    process = Mock()
    process.stdout.readline.side_effect = [
        "Dec 25 00:00:00 dnsmasq query[A] example.test from 127.0.0.1\n",
        "",
    ]
    with (
        patch.dict(
            sys.modules, {"kafka": kafka, "config": SimpleNamespace(config=config)}
        ),
        patch("subprocess.Popen", return_value=process),
        pytest.raises(TimeoutError),
    ):
        runpy.run_path("raspberry-files/producer.py", run_name="__main__")
    assert UUID(client.send.call_args.args[1]["event_id"])
    client.send.return_value.get.assert_called_once_with(timeout=10)
    process.terminate.assert_called_once()
    process.wait.assert_called_once_with(timeout=2)
    client.close.assert_called_once_with(timeout=2)


def test_interrupt_reports_unconfirmed_messages(capsys):
    with patch.object(delivery, "Producer") as factory:
        producer = factory.return_value
        producer.flush.return_value = 1
        with (
            patch.object(delivery, "monotonic", side_effect=[0, 3]),
            pytest.raises(SystemExit) as error,
        ):
            with delivery.producer_session(False):
                raise KeyboardInterrupt
        assert error.value.code == 1
        producer.flush.assert_called_once_with(0)
        producer.purge.assert_called_once()
        producer.close.assert_called_once()
        assert "Unconfirmed" in capsys.readouterr().err


def test_legacy_catalog_topic_is_prepared_without_replacement():
    from scripts.prepare_pipeline_topics import prepare_topics

    legacy = [*TOPICS[:-1], "public_apis_results"]
    admin = Mock()
    ready = Mock(error=None, partitions={0: Mock(error=None, leader=1)})
    admin.list_topics.return_value.topics = dict.fromkeys(legacy, ready)
    prepare_topics(admin, topics=legacy)
    admin.create_topics.assert_not_called()


def test_log_request_preserves_cursor_and_times_out():
    with patch.object(logs.requests, "get", side_effect=logs.requests.Timeout) as get:
        assert logs.get_logs("/logs/ftl", "synthetic", 14) is None
        assert get.call_args.kwargs["params"] == {"nextID": 14}
        assert get.call_args.kwargs["timeout"] == 10


def test_ssh_session_closes_on_timeout():
    from src.producers import producer_3_api_ideas as metrics

    with patch.object(metrics.paramiko, "SSHClient") as ssh:
        ssh.return_value.exec_command.side_effect = TimeoutError("unavailable")
        assert metrics.get_raspberry_uptime() == "Error: unavailable"
        ssh.return_value.close.assert_called_once()


def test_public_api_errors_remain_results():
    from src.producers import producer_4_public_apis as public

    with patch.object(
        public.requests, "get", side_effect=public.requests.Timeout("offline")
    ):
        assert public.call_api("test", "url", "endpoint") == "Error: offline"
