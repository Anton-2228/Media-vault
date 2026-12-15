"""Результаты заданий и действия владельца: консьюмер без брокера, через `handle()`."""

import json
import logging
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    METADATA_PATH,
    RecordingProducer,
    result,
    result_consumer,
    upload_body,
    upload_in,
)
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.metrics import OPERATIONS_STUCK_IN_ROLLBACK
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


def test_failed_rollback_attempt_is_counted_and_scheduled_without_a_job(
    results: ResultConsumer, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    operation = upload_in(wrapper, "rolling_back")
    operation["resends"] = 2

    assert results.handle(result(operation)) is True

    assert operation["state"] == "rolling_back"
    assert operation["attempts"] == 1
    # Следующая попытка — через начальный интервал, удвоенный за каждый прошлый повтор.
    delay = datetime.fromisoformat(operation["next_attempt_at"]) - datetime.now(UTC)
    expected = timedelta(seconds=settings.resend_delay * 4)
    assert expected - timedelta(seconds=5) < delay <= expected
    assert producer.messages == []


def test_redelivered_failed_rollback_result_is_counted_once(
    results: ResultConsumer, wrapper: FakeWrapper, settings: Settings
):
    operation = upload_in(wrapper, "rolling_back")
    message = result(operation)

    for _ in range(settings.max_rollback_attempts + 1):
        assert results.handle(message) is True

    assert operation["state"] == "rolling_back"
    assert operation["attempts"] == 1

    # Результат следующего задания на откат засчитывается.
    operation["resends"] = 1
    assert results.handle(result(operation)) is True
    assert operation["attempts"] == 2


def test_repeated_rollback_errors_lead_to_needs_intervention_after_the_allowed_attempts(
    results: ResultConsumer,
    wrapper: FakeWrapper,
    settings: Settings,
    caplog: pytest.LogCaptureFixture,
):
    operation = upload_in(wrapper, "rolling_back")
    stuck = OPERATIONS_STUCK_IN_ROLLBACK._value.get()

    for _ in range(settings.max_rollback_attempts - 1):
        assert results.handle(result(operation)) is True
        # Следующую попытку отправляет задача повторной отправки.
        operation["resends"] += 1
    assert operation["state"] == "rolling_back"
    assert operation["attempts"] == settings.max_rollback_attempts - 1

    assert results.handle(result(operation)) is True

    assert operation["state"] == "needs_intervention"
    # Блокировка и резервирование остаются, пока операцию не разберет человек.
    assert wrapper.locks and wrapper.reservations
    assert OPERATIONS_STUCK_IN_ROLLBACK._value.get() == stuck + 1
    [error] = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert error.message == "rollback attempts exhausted, operation needs intervention"
    assert error.operation_id == uuid.UUID(operation["id"])


def test_trash_cleaning_result_confirms_the_cleaning(
    results: ResultConsumer, wrapper: FakeWrapper, producer: RecordingProducer
):
    operation = upload_in(wrapper, "completed")

    assert results.handle(result(operation)) is True

    assert operation["trash_cleaned"] is True
    assert operation["state"] == "completed"
    assert producer.messages == []


def test_completed_transfer_then_rollback_sends_a_rollback_job_and_ends_rolled_back(
    client: TestClient,
    results: ResultConsumer,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
):
    response = client.post("/uploads", json=upload_body(client))
    operation_id, token = response.json()["operation_id"], response.json()["upload_token"]
    headers = {"X-Transfer-Token": token, "Content-Length": "3"}
    assert client.put("/ext-authz/transfers/upload", headers=headers).status_code == 200
    body = {"action": "upload", "result": "completed"}
    assert client.post(f"/transfers/{operation_id}/result", json=body).status_code == 204
    operation = wrapper.operations[operation_id]
    # Сервис обработки не смог выполнить шаг.
    operation["state"] = "processing_failed"

    assert results.handle(result(operation)) is True

    assert operation["state"] == "rolling_back"
    assert sent(producer, settings.jobs_topic)[-1]["state"] == "rolling_back"

    operation["state"] = "steps_rolled_back"
    assert results.handle(result(operation)) is True

    assert operation["state"] == "rolled_back"
    assert wrapper.reservations == {} and wrapper.locks == {}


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
