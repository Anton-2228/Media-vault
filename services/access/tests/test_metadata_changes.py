"""Создание изменения метаинформации: блокировка файла, задание внутри запроса, крайний срок,
повтор создания и событие при завершении."""

import json
import uuid
from datetime import UTC, datetime, timedelta

import httpx2 as httpx
import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    RecordingProducer,
    result,
    result_consumer,
    wrapper_client,
)
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient
from test_downloads import stored
from test_tasks import celery, jobs, run

from access.metadata import MAX_DEPTH
from access.owner import OwnerActions
from access.settings import Settings

JSON_PATH = "metadata/telegram/чат/фото.jpg.json"


def change_body(client: TestClient, file_id: str, **overrides) -> dict:
    """Тело изменения метаинформации с только что выданным id."""
    operation_id = client.post("/operation-ids").json()["operation_id"]
    body = {"operation_id": operation_id, "file_id": file_id, "update": {"caption": "новая"}}
    return body | {"delete": ["tags"]} | overrides


def created_without_transition(client: TestClient, wrapper: FakeWrapper, body: dict) -> dict:
    """Операция, которую запрос создал, но не перевел в «в обработке»: обертка пропала между
    созданием и переходом."""

    def lose_the_transition(request: httpx.Request) -> httpx.Response | None:
        if request.url.path.endswith("/transition"):
            return httpx.Response(503, json={"code": "storage_unavailable"})
        return None

    wrapper.before_request = lose_the_transition
    assert client.post("/metadata-changes", json=body).status_code == 503
    wrapper.before_request = lambda _: None
    operation = wrapper.operations[body["operation_id"]]
    assert operation["state"] == "created"
    return operation


def test_change_locks_the_file_and_sends_the_job_within_the_request(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    file_id = stored(wrapper)
    body = change_body(client, file_id)

    response = client.post("/metadata-changes", json=body)

    assert response.status_code == 201
    operation_id = body["operation_id"]
    assert response.json() == {
        "operation_id": operation_id,
        "type": "metadata_change",
        "state": "processing",
    }
    operation = wrapper.operations[operation_id]
    assert (operation["client_id"], operation["client_name"]) == (CLIENT_ID, CLIENT_NAME)
    assert operation["params"] == {
        "file_id": file_id,
        "update": {"caption": "новая"},
        "delete": ["tags"],
    }
    deadline = datetime.fromisoformat(operation["deadline"]) - datetime.now(UTC)
    assert timedelta(seconds=25) < deadline <= timedelta(seconds=30)
    assert wrapper.locks == {file_id: operation_id}
    assert wrapper.reservations == {}
    assert jobs(producer, settings) == [
        {"format_version": 1, "operation_id": operation_id, "state": "processing"}
    ]


def test_second_change_of_the_same_file_is_not_created_while_the_first_goes_on(
    client: TestClient, wrapper: FakeWrapper
):
    file_id = stored(wrapper)
    first = client.post("/metadata-changes", json=change_body(client, file_id)).json()
    body = change_body(client, file_id)

    response = client.post("/metadata-changes", json=body)

    assert response.status_code == 409
    assert response.json()["conflicts"]["files_locked"] == [file_id]
    assert body["operation_id"] not in wrapper.operations
    assert body["operation_id"] in wrapper.issued
    assert wrapper.locks == {file_id: first["operation_id"]}


def test_change_of_a_missing_file_is_not_created_and_the_id_stays_valid(
    client: TestClient, wrapper: FakeWrapper
):
    missing = str(uuid.uuid4())
    body = change_body(client, missing)

    response = client.post("/metadata-changes", json=body)

    assert response.status_code == 409
    assert response.json() == {
        "code": "conflicts",
        "conflicts": {"names_taken": [], "files_locked": [], "files_not_found": [missing]},
    }
    assert wrapper.operations == {}
    assert body["operation_id"] in wrapper.issued
    file_id = stored(wrapper)
    assert client.post("/metadata-changes", json=body | {"file_id": file_id}).status_code == 201


def test_repeat_after_the_file_was_deleted_returns_the_operation(
    client: TestClient, wrapper: FakeWrapper
):
    body = change_body(client, stored(wrapper))
    client.post("/metadata-changes", json=body)
    wrapper.operations[body["operation_id"]]["state"] = "completed"
    wrapper.index_entries.clear()

    response = client.post("/metadata-changes", json=body)

    assert (response.status_code, response.json()["state"]) == (200, "completed")


def test_repeat_returns_the_same_operation_and_a_contradicting_one_is_rejected(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    body = change_body(client, stored(wrapper))
    client.post("/metadata-changes", json=body)

    repeated = client.post("/metadata-changes", json=body)
    contradicting = client.post("/metadata-changes", json=body | {"delete": []})

    assert repeated.status_code == 200
    assert repeated.json()["state"] == "processing"
    assert len(jobs(producer, settings)) == 1
    assert contradicting.status_code == 409
    assert contradicting.json() == {"code": "params_mismatch"}


def test_repeat_sends_the_job_the_first_request_did_not(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    """Первый запрос создал операцию и не перевел ее: повтор, пока срок не истек, доводит ее."""
    body = change_body(client, stored(wrapper))
    created_without_transition(client, wrapper, body)

    response = client.post("/metadata-changes", json=body)

    assert (response.status_code, response.json()["state"]) == (200, "processing")
    assert len(jobs(producer, settings)) == 1


def test_answer_has_the_actual_state_when_the_deadline_task_was_first(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer
):
    body = change_body(client, stored(wrapper))

    def roll_back_first(request: httpx.Request) -> None:
        if request.url.path.endswith("/transition"):
            operation = wrapper.operations[body["operation_id"]]
            operation |= {"state": "rolling_back", "version": operation["version"] + 1}

    wrapper.before_request = roll_back_first

    response = client.post("/metadata-changes", json=body)

    assert (response.status_code, response.json()["state"]) == (201, "rolling_back")
    assert producer.messages == []


def test_job_kafka_did_not_take_is_left_to_the_resend_task(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer
):
    producer.down = True
    body = change_body(client, stored(wrapper))

    response = client.post("/metadata-changes", json=body)

    assert (response.status_code, response.json()["state"]) == (201, "processing")
    assert wrapper.operations[body["operation_id"]]["state"] == "processing"


def test_change_expired_in_created_is_rolled_back_and_the_lock_released(
    client: TestClient,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
):
    operation = created_without_transition(client, wrapper, change_body(client, stored(wrapper)))
    operation["deadline"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    owner = OwnerActions.from_settings(wrapper_client(wrapper), producer, settings)

    run(celery(wrapper, settings, owner), "handle_expired")

    assert operation["state"] == "rolled_back"
    assert wrapper.locks == {}
    assert producer.messages == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"update": ["caption"]},
        {"update": {"caption": "\0"}},
        {"update": {"nested": json.loads("[" * MAX_DEPTH + "]" * MAX_DEPTH)}},
        {"delete": ["caption"]},
        {"delete": [1]},
        {"operation_id": "not-a-uuid"},
    ],
)
def test_change_that_cannot_be_applied_is_rejected_before_anything_is_created(
    client: TestClient, wrapper: FakeWrapper, overrides: dict
):
    body = change_body(client, stored(wrapper), **overrides)

    response = client.post("/metadata-changes", json=body)

    assert response.status_code == 422
    assert wrapper.operations == {}


def test_completed_change_publishes_a_metadata_changed_event(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    file_id = stored(wrapper)
    body = change_body(client, file_id)
    client.post("/metadata-changes", json=body)
    operation = wrapper.operations[body["operation_id"]]
    operation["state"] = "processed"
    content = {"system": {"file_id": file_id}, "custom": {CLIENT_ID: {"caption": "новая"}}}
    wrapper.files[JSON_PATH] = json.dumps(content, ensure_ascii=False).encode()

    assert result_consumer(wrapper, producer, settings).handle(result(operation)) is True

    [event] = [m for topic, _, m in producer.messages if topic == settings.events_topic]
    assert event == {
        "format_version": 1,
        "change_type": "metadata_changed",
        "file_id": file_id,
        "operation_id": body["operation_id"],
        "client_id": CLIENT_ID,
        "client_name": CLIENT_NAME,
        "metadata": content,
    }
    assert operation["state"] == "completed"
    assert wrapper.locks == {}
