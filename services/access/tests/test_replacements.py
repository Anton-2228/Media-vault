"""Создание подмены: проверка расширения, блокировка файла, токен, передача путем загрузки,
повтор создания и событие при завершении."""

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    SHA256,
    RecordingProducer,
    client_headers,
    result,
    result_consumer,
    wrapper_client,
)
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient
from test_downloads import stored
from test_tasks import celery, jobs, run
from test_transfers import check, report

from access.owner import OwnerActions
from access.settings import Settings

JSON_PATH = "metadata/telegram/чат/фото.jpg.json"


def replacement_body(client: TestClient, file_id: str, **overrides) -> dict:
    """Тело создания подмены с только что выданным id."""
    return {
        "operation_id": client.post("/operation-ids").json()["operation_id"],
        "file_id": file_id,
        "extension": "jpg",
        "size": 3,
        "sha256": SHA256,
        "metadata": {"caption": "новая"},
    } | overrides


def test_replacement_locks_the_file_reserves_no_name_and_gives_a_token(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer
):
    file_id = stored(wrapper)
    body = replacement_body(client, file_id)

    response = client.post("/replacements", json=body)

    assert response.status_code == 201
    answer, operation_id = response.json(), body["operation_id"]
    operation = wrapper.operations[operation_id]
    assert (operation["type"], operation["state"]) == ("replace", "created")
    assert (operation["client_id"], operation["client_name"]) == (CLIENT_ID, CLIENT_NAME)
    assert operation["params"] == {
        "file_id": file_id,
        "extension": "jpg",
        "size": 3,
        "sha256": SHA256.lower(),
        "metadata": {"caption": "новая"},
        "temp_path": f"temp/{operation_id}/фото.jpg",
    }
    assert answer == {
        "operation_id": operation_id,
        "state": "created",
        "upload_token": wrapper.tokens[operation_id][0],
        "upload_url": "https://127.0.0.1:8443/transfers/upload",
        "expires_at": operation["deadline"].replace("+00:00", "Z"),
    }
    assert wrapper.locks == {file_id: operation_id}
    assert wrapper.reservations == {}
    assert producer.messages == []


@pytest.mark.parametrize(
    ("name", "extension", "status"),
    [
        ("фото.jpg", "png", 409),
        ("фото.jpg", "", 409),
        ("фото.jpg", ".jpg", 409),
        ("фото.jpg", "JPG", 201),
        ("a.é", "e\u0301", 201),
        # Не прислано: тип проверит по содержимому сервис обработки.
        ("фото.jpg", None, 201),
    ],
)
def test_sent_extension_must_be_the_one_of_the_replaced_file(
    client: TestClient, wrapper: FakeWrapper, name: str, extension: str | None, status: int
):
    body = replacement_body(client, stored(wrapper, name), extension=extension)

    response = client.post("/replacements", json=body)

    assert response.status_code == status
    if status == 409:
        assert response.json() == {"code": "extension_mismatch", "extension": "jpg"}
        assert (wrapper.operations, wrapper.locks) == ({}, {})
        assert body["operation_id"] in wrapper.issued


def test_replacement_of_a_missing_file_is_not_created_and_the_id_stays_valid(
    client: TestClient, wrapper: FakeWrapper
):
    missing = str(uuid.uuid4())
    body = replacement_body(client, missing)

    response = client.post("/replacements", json=body)

    assert response.status_code == 409
    assert response.json() == {
        "code": "conflicts",
        "conflicts": {"names_taken": [], "files_locked": [], "files_not_found": [missing]},
    }
    assert wrapper.operations == {}
    body["file_id"] = stored(wrapper)
    assert client.post("/replacements", json=body).status_code == 201


def test_replacement_of_a_locked_file_is_not_created(client: TestClient, wrapper: FakeWrapper):
    file_id = stored(wrapper)
    first = replacement_body(client, file_id)
    client.post("/replacements", json=first)
    second = replacement_body(client, file_id)

    response = client.post("/replacements", json=second)

    assert response.status_code == 409
    assert response.json()["conflicts"]["files_locked"] == [file_id]
    assert second["operation_id"] not in wrapper.operations
    assert wrapper.locks == {file_id: first["operation_id"]}


@pytest.mark.parametrize(
    "overrides",
    [
        {"size": -1},
        {"size": 21 * 1024**3},
        {"sha256": "ab"},
        {"metadata": ["caption"]},
        {"metadata": {"caption": "\0"}},
        {"extension": 1},
        {"extension": "\0"},
        {"file_id": "not-a-uuid"},
    ],
)
def test_invalid_replacement_is_rejected_before_anything_is_created(
    client: TestClient, wrapper: FakeWrapper, overrides: dict
):
    body = replacement_body(client, stored(wrapper)) | overrides

    assert client.post("/replacements", json=body).status_code == 422
    assert wrapper.operations == {}


def test_repeat_returns_the_same_operation_with_a_new_token(
    client: TestClient, wrapper: FakeWrapper
):
    body = replacement_body(client, stored(wrapper))
    first = client.post("/replacements", json=body).json()

    repeated = client.post("/replacements", json=body)
    contradicting = client.post("/replacements", json=body | {"size": 4})

    assert repeated.status_code == 200
    answer = repeated.json()
    assert answer["upload_token"] != first["upload_token"]
    assert answer | {"upload_token": None} == first | {"upload_token": None}
    assert wrapper.tokens[body["operation_id"]] == [answer["upload_token"]]
    assert contradicting.status_code == 409
    assert contradicting.json() == {"code": "params_mismatch"}


def test_repeat_after_the_file_was_deleted_returns_the_operation_only_to_its_client(
    client: TestClient, wrapper: FakeWrapper
):
    body = replacement_body(client, stored(wrapper))
    client.post("/replacements", json=body)
    wrapper.operations[body["operation_id"]]["state"] = "completed"
    wrapper.index_entries.clear()
    wrapper.locks.clear()

    repeated = client.post("/replacements", json=body)
    foreign = client.post("/replacements", json=body, headers=client_headers(str(uuid.uuid4())))

    assert (repeated.status_code, repeated.json()["state"]) == (200, "completed")
    assert repeated.json()["upload_token"] is None
    assert foreign.status_code == 409
    assert foreign.json()["conflicts"]["files_not_found"] == [body["file_id"]]


def test_transferred_file_moves_the_replacement_to_processing_and_sends_the_job(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    body = replacement_body(client, stored(wrapper))
    operation_id = body["operation_id"]
    token = client.post("/replacements", json=body).json()["upload_token"]

    checked = check(client, token)
    assert checked.status_code == 200
    assert checked.headers["X-Transfer-Action"] == "upload"
    assert checked.headers["X-Transfer-Sha256"] == SHA256.lower()
    assert report(client, operation_id, "completed").status_code == 204

    assert wrapper.operations[operation_id]["state"] == "processing"
    assert jobs(producer, settings) == [
        {"format_version": 1, "operation_id": operation_id, "state": "processing"}
    ]


@pytest.mark.parametrize(
    ("state", "received", "expected"),
    [
        ("created", False, "rolled_back"),
        ("uploading", False, "rolled_back"),
        # Результат передачи потерян, но файл принят целиком.
        ("uploading", True, "processing"),
    ],
)
def test_expired_replacement_is_rolled_back_unless_its_file_is_received(
    client: TestClient,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
    state: str,
    received: bool,
    expected: str,
):
    body = replacement_body(client, stored(wrapper))
    client.post("/replacements", json=body)
    operation = wrapper.operations[body["operation_id"]]
    operation["state"] = state
    operation["deadline"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    if received:
        wrapper.files[operation["params"]["temp_path"]] = b"new"
    owner = OwnerActions.from_settings(wrapper_client(wrapper), producer, settings)

    run(celery(wrapper, settings, owner), "handle_expired")

    assert operation["state"] == expected
    assert bool(wrapper.locks) == received


def test_completed_replacement_publishes_a_replaced_event(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    file_id = stored(wrapper)
    body = replacement_body(client, file_id)
    client.post("/replacements", json=body)
    operation = wrapper.operations[body["operation_id"]]
    operation["state"] = "processed"
    content = {"system": {"file_id": file_id, "size": 3}, "custom": {}}
    wrapper.files[JSON_PATH] = json.dumps(content).encode()

    assert result_consumer(wrapper, producer, settings).handle(result(operation)) is True

    [event] = [m for topic, _, m in producer.messages if topic == settings.events_topic]
    assert (event["change_type"], event["file_id"], event["metadata"]) == (
        "replaced",
        file_id,
        content,
    )
    assert operation["state"] == "completed"
    assert wrapper.locks == {}


def test_client_sees_why_its_file_was_rejected(client: TestClient, wrapper: FakeWrapper):
    body = replacement_body(client, stored(wrapper))
    operation_id = body["operation_id"]
    client.post("/replacements", json=body)
    assert client.get(f"/operations/{operation_id}").json()["failure"] is None
    operation = wrapper.operations[operation_id]
    rejected = {"type": "rejected", "code": "content_type_mismatch", "extension": "jpg"}
    wrapper.steps[operation_id] = [
        {"id": str(uuid.uuid4()), "number": 1, "data": {"type": "transfer_result"}},
        {"id": str(uuid.uuid4()), "number": 2, "data": rejected},
    ]

    for state in ("processing_failed", "rolling_back", "rolled_back"):
        operation["state"] = state
        assert client.get(f"/operations/{operation_id}").json() == {
            "operation_id": operation_id,
            "type": "replace",
            "state": state,
            "failure": {"code": "content_type_mismatch", "extension": "jpg"},
        }

    # Откат по другой причине: отклоненного файла нет.
    del wrapper.steps[operation_id][1]
    assert client.get(f"/operations/{operation_id}").json()["failure"] is None
