"""Сквозные сценарии изменения метаинформации (подшаг 4.1б): изменение и его откат."""

import json
from datetime import datetime

from conftest import Compose, Events, Gateway, Wrapper
from test_crashes import wait_until
from test_upload import CONTENT, unique_source, upload_body

NAME = "фото.jpg"
CHANGE = {"update": {"caption": "пока", "rating": 5}, "delete": ["tags"]}


def uploaded(gateway: Gateway, source: list[str]) -> str:
    """Путь json загруженного файла: метаинформация загрузки — `METADATA` из `test_upload`."""
    operation_id = gateway.issue_id()
    created = gateway.post("/uploads", json=upload_body(operation_id, source))
    assert created.status_code == 201, created.text
    assert gateway.upload(created.json()["upload_token"], CONTENT).status_code == 204
    assert gateway.wait_until_final(operation_id) == "completed"
    return "/".join(["metadata", *source, f"{NAME}.json"])


def change(gateway: Gateway, file_id: str) -> str:
    operation_id = gateway.issue_id()
    created = gateway.post(
        "/metadata-changes", json={"operation_id": operation_id, "file_id": file_id, **CHANGE}
    )
    assert created.status_code == 201, created.text
    return operation_id


def test_metadata_change(gateway: Gateway, wrapper: Wrapper, events: Events) -> None:
    source = unique_source()
    json_path = uploaded(gateway, source)
    before = wrapper.read_json(json_path)
    file_id = before["system"]["file_id"]

    operation_id = change(gateway, file_id)
    assert gateway.wait_until_final(operation_id) == "completed"

    after = wrapper.read_json(json_path)
    me = gateway.client_id
    assert after["custom"] == {me: {"caption": "пока", "rating": 5}}
    added, changed = after["system"]["history"]
    assert added == before["system"]["history"][0]
    assert (changed["operation_id"], changed["change_type"], changed["client_id"]) == (
        operation_id,
        "metadata_changed",
        me,
    )
    at = changed["changed_at"]
    keys = after["system"]["custom_authorship"][me]["keys"]
    old_caption = before["system"]["custom_authorship"][me]["keys"]["caption"]
    assert keys == {
        "caption": {"added_at": old_caption["added_at"], "modified_at": at},
        "rating": {"added_at": at, "modified_at": at},
    }
    unchanged = {key for key in before["system"] if key not in ("history", "custom_authorship")}
    assert {key: after["system"][key] for key in unchanged} == {
        key: before["system"][key] for key in unchanged
    }

    entry = wrapper.index_entry(file_id)
    assert entry is not None
    assert entry["modified_by"] == me
    assert datetime.fromisoformat(entry["modified_at"]) == datetime.fromisoformat(at)

    [event] = events.of_operation(operation_id)
    assert (event["change_type"], event["file_id"], event["metadata"]) == (
        "metadata_changed",
        file_id,
        after,
    )
    assert wrapper.conflicts(file_id, source, NAME)["files_locked"] == []
    # Прежний json лежал в корзине до завершения, после него корзину очищает задание.
    trashed = f"trash/{operation_id}/{json_path}"
    wait_until(lambda: not wrapper.file_info(trashed)["exists"], "корзина очищена")


def test_metadata_change_rollback(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Json без поля `extension`: новый json из него выводится и записывается, а индексная
    запись — нет. Это ошибка шага, и операция откатывается после двух шагов. Json правится
    командой в контейнере обертки, поэтому сценарий рассчитан на ее локальное хранилище."""
    source = unique_source()
    json_path = uploaded(gateway, source)
    broken = wrapper.read_json(json_path)
    file_id = broken["system"]["file_id"]
    del broken["system"]["extension"]
    text = json.dumps(broken, ensure_ascii=False)
    compose.exec(
        "wrapper", "sh", "-c", 'printf %s "$1" > "$2"', "sh", text, f"/storage/{json_path}"
    )
    entry = wrapper.index_entry(file_id)

    operation_id = change(gateway, file_id)
    assert gateway.wait_until_final(operation_id) == "rolled_back"

    # Json побайтно прежний, корзина пуста, индексная запись прежняя, блокировка снята.
    assert wrapper.read(json_path) == text.encode()
    assert not wrapper.file_info(f"trash/{operation_id}/{json_path}")["exists"]
    assert wrapper.index_entry(file_id) == entry
    assert [step["data"]["type"] for step in wrapper.steps(operation_id)] == [
        "move",
        "write_json",
        "undo",
        "undo",
    ]
    assert wrapper.conflicts(file_id, source, NAME)["files_locked"] == []
    assert events.of_operation(operation_id) == []
