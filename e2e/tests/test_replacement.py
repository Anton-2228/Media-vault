"""Сквозные сценарии подмены файла (подшаги 4.2б–4.2г): подмена, ее откат и отказ
по содержимому файла."""

import base64
import hashlib
import json

from conftest import Compose, Events, Gateway, Wrapper
from test_crashes import wait_until
from test_metadata_change import NAME, uploaded
from test_upload import CONTENT, SHA256, unique_source

# Настоящий jpg 8×8: сервис обработки декодирует новый файл.
NEW_CONTENT = base64.b64decode(
    "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAgGBgcGBQgHBwcJCQgKDBQNDAsLDBkSEw8UHRofHh0aHBwgJC4nICIsIx"
    "wcKDcpLDAxNDQ0Hyc5PTgyPC4zNDL/2wBDAQkJCQwLDBgNDRgyIRwhMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIy"
    "MjIyMjIyMjIyMjIyMjIyMjIyMjIyMjL/wAARCAAIAAgDASIAAhEBAxEB/8QAFQABAQAAAAAAAAAAAAAAAAAAAAb/xA"
    "AUEAEAAAAAAAAAAAAAAAAAAAAA/8QAFQEBAQAAAAAAAAAAAAAAAAAABgf/xAAUEQEAAAAAAAAAAAAAAAAAAAAA/9oA"
    "DAMBAAIRAxEAPwCLAGVxf//Z"
)
NEW_SHA256 = hashlib.sha256(NEW_CONTENT).hexdigest()


def replace(gateway: Gateway, file_id: str, content: bytes = NEW_CONTENT) -> str:
    """Создать подмену, не называя расширения, и передать новый файл."""
    operation_id = gateway.issue_id()
    body = {
        "operation_id": operation_id,
        "file_id": file_id,
        "size": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
        "metadata": {"caption": "пока"},
    }
    created = gateway.post("/replacements", json=body)
    assert created.status_code == 201, created.text
    assert gateway.upload(created.json()["upload_token"], content).status_code == 204
    return operation_id


def test_replacement(gateway: Gateway, wrapper: Wrapper, events: Events) -> None:
    source = unique_source()
    json_path = uploaded(gateway, source)
    file_path = "/".join(["file_storage", *source, NAME])
    before = wrapper.read_json(json_path)
    file_id = before["system"]["file_id"]
    old_entry = wrapper.index_entry(file_id)

    operation_id = replace(gateway, file_id)
    assert gateway.wait_until_final(operation_id) == "completed"

    assert wrapper.read(file_path) == NEW_CONTENT
    after = wrapper.read_json(json_path)
    assert after["custom"] == {gateway.client_id: {"caption": "пока", "tags": ["e2e"]}}
    added, replaced = after["system"]["history"]
    assert added == before["system"]["history"][0]
    assert (replaced["operation_id"], replaced["change_type"]) == (operation_id, "replaced")
    changed = ("size", "sha256", "history", "custom_authorship")
    assert (after["system"]["size"], after["system"]["sha256"]) == (len(NEW_CONTENT), NEW_SHA256)
    assert {key: value for key, value in after["system"].items() if key not in changed} == {
        key: value for key, value in before["system"].items() if key not in changed
    }

    entry = wrapper.index_entry(file_id)
    assert old_entry is not None and entry is not None
    assert (entry["size"], entry["sha256"]) == (len(NEW_CONTENT), NEW_SHA256)
    assert entry["file_path"] == old_entry["file_path"] == file_path

    [event] = events.of_operation(operation_id)
    assert (event["change_type"], event["file_id"], event["metadata"]) == (
        "replaced",
        file_id,
        after,
    )
    assert wrapper.conflicts(file_id, source, NAME)["files_locked"] == []
    trash = f"trash/{operation_id}"
    wait_until(
        lambda: (
            not any(wrapper.file_info(f"{trash}/{p}")["exists"] for p in (file_path, json_path))
        ),
        "корзина очищена",
    )


def test_replacement_rollback(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Json без поля `extension`, как в откате изменения метаинформации: ошибка на индексной
    записи, когда новые файл и json уже на месте. Рассчитан на локальное хранилище обертки."""
    source = unique_source()
    json_path = uploaded(gateway, source)
    file_path = "/".join(["file_storage", *source, NAME])
    broken = wrapper.read_json(json_path)
    file_id = broken["system"]["file_id"]
    del broken["system"]["extension"]
    text = json.dumps(broken, ensure_ascii=False)
    compose.exec(
        "wrapper", "sh", "-c", 'printf %s "$1" > "$2"', "sh", text, f"/storage/{json_path}"
    )
    entry = wrapper.index_entry(file_id)

    operation_id = replace(gateway, file_id)
    assert gateway.wait_until_final(operation_id) == "rolled_back"

    assert wrapper.file_info(file_path) == {"exists": True, "size": len(CONTENT), "sha256": SHA256}
    assert wrapper.read(json_path) == text.encode()
    assert wrapper.index_entry(file_id) == entry
    for path in (
        f"trash/{operation_id}/{file_path}",
        f"trash/{operation_id}/{json_path}",
        f"temp/{operation_id}/{NAME}",
    ):
        assert not wrapper.file_info(path)["exists"], path
    assert [step["data"]["type"] for step in wrapper.steps(operation_id)] == [
        "transfer_result",
        *["move"] * 3,
        "write_json",
        *["undo"] * 5,
    ]
    assert wrapper.conflicts(file_id, source, NAME)["files_locked"] == []
    assert events.of_operation(operation_id) == []


def test_replacement_with_content_of_another_type(
    gateway: Gateway, wrapper: Wrapper, events: Events
) -> None:
    """Png больше одного чтения на замену `.jpg`: прежний файл не тронут, причина видна
    сервису-пользователю в состоянии операции."""
    source = unique_source()
    json_path = uploaded(gateway, source)
    before = wrapper.read(json_path)
    file_id = wrapper.read_json(json_path)["system"]["file_id"]

    operation_id = replace(gateway, file_id, b"\x89PNG\r\n\x1a\n" + b"\0" * 5_000_000)
    assert gateway.wait_until_final(operation_id) == "rolled_back"

    assert gateway.get(f"/operations/{operation_id}").json()["failure"] == {
        "code": "content_type_mismatch",
        "extension": "jpg",
    }
    assert wrapper.read("/".join(["file_storage", *source, NAME])) == CONTENT
    assert wrapper.read(json_path) == before
    assert not wrapper.file_info(f"temp/{operation_id}/{NAME}")["exists"]
    assert [step["data"]["type"] for step in wrapper.steps(operation_id)] == [
        "transfer_result",
        "rejected",
        "undo",
    ]
    assert wrapper.conflicts(file_id, source, NAME)["files_locked"] == []
    assert events.of_operation(operation_id) == []
