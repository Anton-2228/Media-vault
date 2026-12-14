"""Результаты заданий и действия владельца: консьюмер без брокера, через `handle()`."""

import json
import logging

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    METADATA_PATH,
    RecordingProducer,
    result,
    result_consumer,
    upload_in,
)
from fake_wrapper import FakeWrapper

from access.results import ResultConsumer
from access.settings import Settings


@pytest.fixture
def results(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
) -> ResultConsumer:
    return result_consumer(wrapper, producer, settings)


def sent(producer: RecordingProducer, topic: str) -> list[dict]:
    return [message for sent_topic, _, message in producer.messages if sent_topic == topic]


def test_processed_upload_publishes_one_event_completes_and_sends_trash_cleaning(
    results: ResultConsumer, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    operation = upload_in(wrapper, "processed")

    assert results.handle(result(operation)) is True

    [event] = sent(producer, settings.events_topic)
    assert event == {
        "format_version": 1,
        "change_type": "added",
        "file_id": operation["params"]["file_id"],
        "operation_id": operation["id"],
        "client_id": CLIENT_ID,
        "client_name": CLIENT_NAME,
        "metadata": json.loads(wrapper.files[METADATA_PATH]),
    }
    assert operation["state"] == "completed"
    assert wrapper.reservations == {} and wrapper.locks == {}
    assert sent(producer, settings.jobs_topic) == [
        {"format_version": 1, "operation_id": operation["id"], "state": "completed"}
    ]
    # Ключ события — id операции, как у всех сообщений кафки.
    assert {str(key) for _, key, _ in producer.messages} == {operation["id"]}


def test_event_is_published_before_completion_and_again_after_a_crash_between_them(
    results: ResultConsumer,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
):
    operation = upload_in(wrapper, "processed")
    send = producer.send

    def send_and_lose_the_wrapper(topic, key, message):
        send(topic, key, message)
        # Сервис «упал» после подтверждения кафки, до перевода в «завершена».
        wrapper.unavailable = True

    monkeypatch.setattr(producer, "send", send_and_lose_the_wrapper)
    assert results.handle(result(operation)) is False
    assert operation["state"] == "processed"

    monkeypatch.undo()
    wrapper.unavailable = False
    assert results.handle(result(operation)) is True

    assert len(sent(producer, settings.events_topic)) == 2
    assert operation["state"] == "completed"


def test_event_not_accepted_by_kafka_leaves_the_operation_processed_and_uncommitted(
    results: ResultConsumer, wrapper: FakeWrapper, producer: RecordingProducer
):
    operation = upload_in(wrapper, "processed")
    producer.down = True

    assert results.handle(result(operation)) is False

    assert operation["state"] == "processed"
    assert wrapper.calls("POST", f"/operations/{operation['id']}/complete") == 0


def test_processing_failed_is_rolled_back_with_one_rollback_job(
    results: ResultConsumer, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    operation = upload_in(wrapper, "processing_failed")

    assert results.handle(result(operation)) is True

    assert operation["state"] == "rolling_back"
    assert sent(producer, settings.jobs_topic) == [
        {"format_version": 1, "operation_id": operation["id"], "state": "rolling_back"}
    ]
    assert len(producer.messages) == 1


def test_steps_rolled_back_ends_in_rolled_back_with_name_and_lock_released(
    results: ResultConsumer, wrapper: FakeWrapper, producer: RecordingProducer
):
    operation = upload_in(wrapper, "steps_rolled_back")
    wrapper.tokens[operation["id"]] = ["token-hash"]

    assert results.handle(result(operation)) is True

    assert operation["state"] == "rolled_back"
    assert wrapper.reservations == {} and wrapper.locks == {}
    assert operation["id"] not in wrapper.tokens
    assert producer.messages == []


@pytest.mark.parametrize(
    ("state", "reported"),
    [
        ("completed", "processed"),
        ("rolled_back", "steps_rolled_back"),
        ("rolling_back", "processing_failed"),
        ("processed", "processing_failed"),
    ],
)
def test_stale_result_changes_nothing(
    results: ResultConsumer,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    caplog: pytest.LogCaptureFixture,
    state: str,
    reported: str,
):
    operation = upload_in(wrapper, state)
    before = dict(operation)

    with caplog.at_level(logging.WARNING):
        assert results.handle(result(operation, reported)) is True

    assert operation == before
    assert producer.messages == []
    assert [r.message for r in caplog.records] == ["stale result"]


@pytest.mark.parametrize("state", ["rolling_back", "completed"])
def test_results_left_to_the_next_substep_are_acknowledged_without_action(
    results: ResultConsumer, wrapper: FakeWrapper, producer: RecordingProducer, state: str
):
    operation = upload_in(wrapper, state)
    before = dict(operation)

    assert results.handle(result(operation)) is True

    assert operation == before
    assert producer.messages == []


def test_unavailable_wrapper_leaves_the_result_uncommitted(
    results: ResultConsumer, wrapper: FakeWrapper
):
    operation = upload_in(wrapper, "steps_rolled_back")
    wrapper.unavailable = True

    assert results.handle(result(operation)) is False


def test_operation_moved_on_concurrently_is_not_acted_on_twice(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    operation = upload_in(wrapper, "processed")
    first = result_consumer(wrapper, producer, settings)
    late = result_consumer(wrapper, producer, settings)
    # Второй прочитал операцию до того, как первый ее завершил.
    stale_copy = late._wrapper.get_operation(operation["id"])

    assert first.handle(result(operation)) is True
    late._owner.act(stale_copy)

    assert operation["state"] == "completed"
    assert len(sent(producer, settings.jobs_topic)) == 1


@pytest.mark.parametrize("body", [b"not json", b'{"format_version": 1}'])
def test_malformed_result_is_committed(results: ResultConsumer, body: bytes):
    assert results.handle(body) is True
