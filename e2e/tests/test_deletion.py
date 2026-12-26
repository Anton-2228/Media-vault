"""Сквозные сценарии удаления списка файлов (подшаг 4.3б): удаление и его откат."""

import json

from conftest import Compose, Events, Gateway, Wrapper
from test_crashes import wait_until
from test_upload import CONTENT, unique_source, upload_body


def upload(gateway: Gateway, wrapper: Wrapper, source: list[str], name: str) -> tuple[str, str]:
    """Загрузить файл. Ответ — его id и путь относительно `file_storage/`."""
    operation_id = gateway.issue_id()
    created = gateway.post("/uploads", json=upload_body(operation_id, source, name=name))
    assert created.status_code == 201, created.text
    assert gateway.upload(created.json()["upload_token"], CONTENT).status_code == 204
    assert gateway.wait_until_final(operation_id) == "completed"
    path = "/".join([*source, name])
    return wrapper.read_json(f"metadata/{path}.json")["system"]["file_id"], path


def delete(gateway: Gateway, *file_ids: str) -> str:
    operation_id = gateway.issue_id()
    body = {"operation_id": operation_id, "file_ids": list(file_ids)}
    created = gateway.post("/deletions", json=body)
    assert created.status_code == 201, created.text
    return operation_id


def test_deletion(gateway: Gateway, wrapper: Wrapper, events: Events) -> None:
    parent = unique_source()
    source = [*parent, "2024"]
    files = dict(upload(gateway, wrapper, source, name) for name in ("1.jpg", "2.jpg"))
    documents = {id: wrapper.read_json(f"metadata/{path}.json") for id, path in files.items()}
    issued = gateway.post("/downloads", json={"file_ids": list(files)}).json()["files"]

    operation_id = delete(gateway, *files)
    assert gateway.wait_until_final(operation_id) == "completed"

    stored = [
        p for path in files.values() for p in (f"file_storage/{path}", f"metadata/{path}.json")
    ]
    assert not any(wrapper.file_info(path)["exists"] for path in stored)
    assert [wrapper.index_entry(file_id) for file_id in files] == [None, None]
    published = events.of_operation(operation_id)
    assert {event["change_type"] for event in published} == {"deleted"}
    assert [(event["file_id"], event["metadata"]) for event in published] == list(documents.items())
    for item in issued:
        refused = gateway.download(item["download_token"])
        assert (refused.status_code, refused.json()) == (404, {"code": "file_not_found"})
    wait_until(
        lambda: not any(wrapper.file_info(f"trash/{operation_id}/{p}")["exists"] for p in stored),
        "корзина очищена",
    )

    # Имена свободны, а пустая директория источника уступает место файлу с ее именем.
    upload(gateway, wrapper, parent, "2024")


def test_deletion_rollback(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Json второго файла без поля `extension`: индексную запись из него не восстановить, это
    ошибка шага, когда первый файл уже удален. Рассчитан на локальное хранилище обертки."""
    source = unique_source()
    files = dict(upload(gateway, wrapper, source, name) for name in ("1.jpg", "2.jpg", "3.jpg"))
    broken_path = f"metadata/{list(files.values())[1]}.json"
    broken = wrapper.read_json(broken_path)
    del broken["system"]["extension"]
    text = json.dumps(broken, ensure_ascii=False)
    compose.exec(
        "wrapper", "sh", "-c", 'printf %s "$1" > "$2"', "sh", text, f"/storage/{broken_path}"
    )
    entries = [wrapper.index_entry(file_id) for file_id in files]
    documents = [wrapper.read(f"metadata/{path}.json") for path in files.values()]

    operation_id = delete(gateway, *files)
    assert gateway.wait_until_final(operation_id) == "rolled_back"

    assert [wrapper.index_entry(file_id) for file_id in files] == entries
    assert [wrapper.read(f"metadata/{path}.json") for path in files.values()] == documents
    assert all(wrapper.read(f"file_storage/{path}") == CONTENT for path in files.values())
    # Третий файл не тронут.
    assert [step["data"]["type"] for step in wrapper.steps(operation_id)] == [
        *["move", "move", "index_entry"],
        *["move", "move"],
        *["undo"] * 5,
    ]
    for file_id, path in files.items():
        assert wrapper.conflicts(file_id, source, path.rpartition("/")[2])["files_locked"] == []
    assert events.of_operation(operation_id) == []
