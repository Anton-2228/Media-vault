"""Создание удаления списка файлов: блокировки и имена, задание внутри запроса, крайний срок,
события удаления при завершении и чтения файла посреди удаления."""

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
    upload_body,
    wrapper_client,
)
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient
from test_downloads import check, create_download, stored, tokens
from test_replacements import replacement_body
from test_tasks import celery, jobs, run

from access.owner import OwnerActions
from access.settings import Settings


def deletion_body(client: TestClient, *file_ids: str) -> dict:
    """Тело удаления с только что выданным id."""
    operation_id = client.post("/operation-ids").json()["operation_id"]
    return {"operation_id": operation_id, "file_ids": list(file_ids)}


def process(wrapper: FakeWrapper, operation_id: str) -> dict[str, dict]:
    """Сервис обработки выполнил удаление: json в корзине, индексных записей нет. Ответ — json
    каждого файла."""
    operation = wrapper.operations[operation_id]
    contents = {}
    for file_id in operation["params"]["file_ids"]:
        [entry] = [e for e in wrapper.index_entries if e["file_id"] == file_id]
        wrapper.index_entries.remove(entry)
        trashed = f"trash/{operation_id}/{entry['metadata_path']}"
        contents[file_id] = {"system": {"file_id": file_id, "name": entry["name"]}, "custom": {}}
        wrapper.files[trashed] = json.dumps(contents[file_id], ensure_ascii=False).encode()
        steps = wrapper.steps.setdefault(operation_id, [])
        data = {"type": "index_entry", "action": "delete", "file_id": file_id, "previous": trashed}
        for step in ({"type": "move"}, {"type": "move"}, data):
            number = len(steps) + 1
            steps.append({"id": str(uuid.uuid4()), "number": number, "data": step})
    operation["state"] = "processed"
    return contents


def test_deletion_locks_files_reserves_names_and_sends_the_job(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    first, second = stored(wrapper, "1.jpg"), stored(wrapper, "2.jpg")
    # Повтор id в списке второго удаления не дает.
    body = deletion_body(client, first, second, first)

    response = client.post("/deletions", json=body)

    operation_id = body["operation_id"]
    assert response.status_code == 201
    assert response.json() == {
        "operation_id": operation_id,
        "type": "delete",
        "state": "processing",
    }
    assert wrapper.operations[operation_id]["params"] == {"file_ids": [first, second]}
    assert wrapper.locks == {first: operation_id, second: operation_id}
    assert wrapper.reservations == {
        ("telegram/чат", "1.jpg"): operation_id,
        ("telegram/чат", "2.jpg"): operation_id,
    }
    assert jobs(producer, settings) == [
        {"format_version": 1, "operation_id": operation_id, "state": "processing"}
    ]

    repeated = client.post("/deletions", json=body)
    contradicting = client.post("/deletions", json=body | {"file_ids": [first]})
    assert (repeated.status_code, repeated.json()) == (200, response.json())
    assert (contradicting.status_code, contradicting.json()["code"]) == (409, "params_mismatch")
    assert len(jobs(producer, settings)) == 1


def test_list_with_a_missing_and_a_locked_file_deletes_nothing(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer
):
    free, locked, missing = stored(wrapper, "1.jpg"), stored(wrapper, "2.jpg"), str(uuid.uuid4())
    wrapper.locks[locked] = "other"
    body = deletion_body(client, free, locked, missing)

    response = client.post("/deletions", json=body)

    assert response.status_code == 409
    assert response.json() == {
        "code": "conflicts",
        "conflicts": {
            "names_taken": [],
            "files_locked": [locked],
            "files_not_found": [missing],
        },
    }
    assert wrapper.operations == {}
    assert (wrapper.locks, wrapper.reservations) == ({locked: "other"}, {})
    assert body["operation_id"] in wrapper.issued
    assert producer.messages == []


@pytest.mark.parametrize("count", [0, 1001])
def test_list_of_a_wrong_length_is_rejected(client: TestClient, wrapper: FakeWrapper, count: int):
    body = deletion_body(client, *(str(uuid.uuid4()) for _ in range(count)))

    assert client.post("/deletions", json=body).status_code == 422
    assert wrapper.operations == {}


def test_deletion_expired_in_created_frees_files_and_names(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    body = deletion_body(client, stored(wrapper))
    # Обертка пропала между созданием и переходом.
    wrapper.before_request = lambda request: (
        httpx.Response(503) if request.url.path.endswith("/transition") else None
    )
    assert client.post("/deletions", json=body).status_code == 503
    wrapper.before_request = lambda _: None
    operation = wrapper.operations[body["operation_id"]]
    operation["deadline"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    owner = OwnerActions.from_settings(wrapper_client(wrapper), producer, settings)

    run(celery(wrapper, settings, owner), "handle_expired")

    assert operation["state"] == "rolled_back"
    assert (wrapper.locks, wrapper.reservations) == ({}, {})
    assert producer.messages == []


def test_completed_deletion_publishes_an_event_per_file_before_completing(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings
):
    files = [stored(wrapper, "1.jpg"), stored(wrapper, "2.jpg")]
    body = deletion_body(client, *files)
    client.post("/deletions", json=body)
    contents = process(wrapper, body["operation_id"])
    operation = wrapper.operations[body["operation_id"]]
    consumer = result_consumer(wrapper, producer, settings)
    message = result(operation)

    def events() -> list[dict]:
        return [m for topic, _, m in producer.messages if topic == settings.events_topic]

    # Обертка пропала перед завершением: все события уже в кафке, операция не завершена.
    wrapper.before_request = lambda request: (
        httpx.Response(503) if request.url.path.endswith("/complete") else None
    )
    assert consumer.handle(message) is False
    assert (operation["state"], len(events())) == ("processed", 2)
    wrapper.before_request = lambda _: None
    producer.messages.clear()

    assert consumer.handle(message) is True

    assert events() == [
        {
            "format_version": 1,
            "change_type": "deleted",
            "file_id": file_id,
            "operation_id": body["operation_id"],
            "client_id": CLIENT_ID,
            "client_name": CLIENT_NAME,
            "metadata": contents[file_id],
        }
        for file_id in files
    ]
    assert operation["state"] == "completed"
    assert (wrapper.locks, wrapper.reservations) == ({}, {})
    # Последним уходит задание на очистку корзины.
    assert jobs(producer, settings)[-1]["state"] == "completed"


def test_file_in_the_middle_of_a_deletion_is_changing_not_missing(
    client: TestClient, wrapper: FakeWrapper
):
    """Индексной записи уже нет, но откат может ее вернуть: «файла нет» было бы неправдой."""
    file_id = stored(wrapper)
    issued = tokens(create_download(client, file_id))[file_id]
    body = deletion_body(client, file_id)
    client.post("/deletions", json=body)
    process(wrapper, body["operation_id"])

    query = client.post("/metadata-queries", json={"file_ids": [file_id]})
    replacement = client.post("/replacements", json=replacement_body(client, file_id))
    upload = client.post("/uploads", json=upload_body(client))

    assert (query.json()["files"], query.json()["changing"]) == ([], [file_id])
    assert replacement.json()["conflicts"]["files_locked"] == [file_id]
    assert replacement.json()["conflicts"]["files_not_found"] == []
    assert upload.json()["conflicts"]["names_taken"] == [
        {"source": "telegram/чат", "name": "фото.jpg"}
    ]
    assert check(client, issued).json() == {"code": "file_locked"}
    # Новое скачивание получает токен, и он тоже ждет конца удаления.
    late = tokens(create_download(client, file_id))[file_id]
    assert check(client, late).json() == {"code": "file_locked"}

    wrapper.locks.clear()
    assert check(client, issued).json() == {"code": "file_not_found"}
