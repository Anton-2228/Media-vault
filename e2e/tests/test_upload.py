"""Сквозные сценарии загрузки (шаг 2.5а): успешная загрузка, загрузка без сохранения имени,
повтор запроса создания."""

import hashlib
from typing import Any
from uuid import uuid4

from conftest import Events, Gateway, Wrapper

CONTENT = "Содержимое файла сквозного теста\n".encode() * 100
SHA256 = hashlib.sha256(CONTENT).hexdigest()
METADATA = {"caption": "привет", "tags": ["e2e"]}


def unique_source() -> list[str]:
    """Свой источник у каждого теста: следы прошлых запусков ему не мешают."""
    return ["e2e", uuid4().hex, "чат"]


def upload_body(operation_id: str, source: list[str], **overrides: Any) -> dict[str, Any]:
    body = {
        "operation_id": operation_id,
        "source": source,
        "name": "фото.jpg",
        "keep_name": True,
        "size": len(CONTENT),
        "sha256": SHA256,
        "metadata": METADATA,
    }
    return body | overrides


def assert_stored(
    gateway: Gateway,
    wrapper: Wrapper,
    events: Events,
    operation_id: str,
    source: list[str],
    stored_name: str,
) -> None:
    """Следы успешной загрузки: файл, json, индексная запись, одно событие, блокировки нет."""
    path = "/".join([*source, stored_name])
    assert wrapper.file_info(f"file_storage/{path}") == {
        "exists": True,
        "size": len(CONTENT),
        "sha256": SHA256,
    }
    assert not wrapper.file_info(f"temp/{operation_id}/{stored_name}")["exists"]

    document = wrapper.read_json(f"metadata/{path}.json")
    system = document["system"]
    file_id = system["file_id"]
    author = {"client_id": gateway.client_id, "client_name": gateway.client_name}
    assert (system["name"], system["source"], system["size"], system["sha256"]) == (
        stored_name,
        source,
        len(CONTENT),
        SHA256,
    )
    assert system["added_by"] == author
    assert [(entry["operation_id"], entry["change_type"]) for entry in system["history"]] == [
        (operation_id, "added")
    ]
    assert document["custom"] == {gateway.client_id: METADATA}

    # Файл есть в индексе под своим именем, блокировка снята.
    assert wrapper.conflicts(file_id, source, stored_name) == {
        "names_taken": [{"source": "/".join(source), "name": stored_name}],
        "files_locked": [],
        "files_not_found": [],
    }

    [event] = events.of_operation(operation_id)
    expected = {
        "format_version": 1,
        "change_type": "added",
        "file_id": file_id,
        "operation_id": operation_id,
        **author,
        "metadata": document,
    }
    assert {key: event.get(key) for key in expected} == expected


def test_upload(gateway: Gateway, wrapper: Wrapper, events: Events) -> None:
    operation_id = gateway.issue_id()
    source = unique_source()

    created = gateway.post("/uploads", json=upload_body(operation_id, source))
    assert created.status_code == 201, created.text
    assert created.json()["state"] == "created"
    assert gateway.upload(created.json()["upload_token"], CONTENT).status_code == 204

    assert gateway.wait_until_final(operation_id) == "completed"
    assert_stored(gateway, wrapper, events, operation_id, source, "фото.jpg")


def test_upload_without_keeping_name(gateway: Gateway, wrapper: Wrapper, events: Events) -> None:
    operation_id = gateway.issue_id()
    source = unique_source()

    created = gateway.post("/uploads", json=upload_body(operation_id, source, keep_name=False))
    assert created.status_code == 201, created.text
    assert gateway.upload(created.json()["upload_token"], CONTENT).status_code == 204

    assert gateway.wait_until_final(operation_id) == "completed"
    [event] = events.of_operation(operation_id)
    assert_stored(gateway, wrapper, events, operation_id, source, f"{event['file_id']}.jpg")

    # Присланное имя не резервировалось и не попало в индекс: под ним можно загружать.
    again = gateway.post("/uploads", json=upload_body(gateway.issue_id(), source))
    assert again.status_code == 201, again.text


def test_repeated_creation(gateway: Gateway, wrapper: Wrapper, events: Events) -> None:
    operation_id = gateway.issue_id()
    source = unique_source()
    body = upload_body(operation_id, source)

    first = gateway.post("/uploads", json=body)
    repeat = gateway.post("/uploads", json=body)
    assert (first.status_code, repeat.status_code) == (201, 200)
    assert repeat.json()["operation_id"] == operation_id
    assert repeat.json()["upload_token"] != first.json()["upload_token"]
    assert repeat.json()["expires_at"] == first.json()["expires_at"]

    mismatch = gateway.post("/uploads", json=body | {"name": "другое.jpg"})
    assert mismatch.status_code == 409
    assert mismatch.json() == {"code": "params_mismatch"}

    # Повтор заменил токен: прежний не действует, новый действует.
    assert gateway.upload(first.json()["upload_token"], CONTENT).status_code == 401
    assert gateway.upload(repeat.json()["upload_token"], CONTENT).status_code == 204
    assert gateway.wait_until_final(operation_id) == "completed"

    # Повтор после ухода из «создана» возвращает операцию без токена.
    after = gateway.post("/uploads", json=body)
    assert after.status_code == 200
    assert after.json() == {
        "operation_id": operation_id,
        "state": "completed",
        "upload_token": None,
        "upload_url": None,
        "expires_at": None,
    }
    assert_stored(gateway, wrapper, events, operation_id, source, "фото.jpg")
