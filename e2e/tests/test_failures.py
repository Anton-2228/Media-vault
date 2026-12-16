"""Сквозные сценарии отказа загрузки (шаг 2.5б): занятое имя, оборванная передача,
несовпадение хеша, повторное использование токена, истечение ttl токена.

После каждого отказа операция в «откачена», и в хранилище и в базе знаний нет ее следов, кроме
самой операции и ее шагов. При занятом имени операция не создается.
"""

import time
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from conftest import TIMEOUT, Gateway, Wrapper
from test_upload import CONTENT, unique_source, upload_body


class Disconnected(Exception):
    """Клиент оборвал соединение посреди тела файла."""


def create_upload(gateway: Gateway, source: list[str]) -> tuple[str, str]:
    """Id созданной операции загрузки и ее одноразовый токен."""
    operation_id = gateway.issue_id()
    created = gateway.post("/uploads", json=upload_body(operation_id, source))
    assert created.status_code == 201, created.text
    return operation_id, created.json()["upload_token"]


def wait_past_deadline(wrapper: Wrapper, operation_id: str) -> None:
    """Дождаться крайнего срока текущего состояния операции.

    Сроки по умолчанию — минуты и часы, поэтому без коротких сроков из корневого `.env`
    (`README.md`) тест пропускается.
    """
    deadline = datetime.fromisoformat(wrapper.operation(operation_id)["deadline"])
    left = (deadline - datetime.now(UTC)).total_seconds()
    if left > TIMEOUT / 2:
        pytest.skip(f"крайний срок через {left:.0f} с: задайте короткие сроки, см. README.md")
    time.sleep(max(left, 0) + 0.5)


def assert_rolled_back(
    gateway: Gateway, wrapper: Wrapper, operation_id: str, token: str, reason: str | None
) -> None:
    """Операция откачена, от нее остались только она сама и шаг результата передачи.

    `reason` — причина обрыва в шаге результата; `None` — передачи не было, шагов нет.
    """
    assert gateway.wait_until_final(operation_id) == "rolled_back"
    aborted = {"type": "transfer_result", "action": "upload", "result": "aborted", "reason": reason}
    steps: list[dict[str, Any]] = [] if reason is None else [aborted]
    assert [step["data"] for step in wrapper.steps(operation_id)] == steps

    params = wrapper.operation(operation_id)["params"]
    source, name, file_id = params["source"], params["stored_name"], params["file_id"]
    path = "/".join([*source, name])
    for leftover in (params["temp_path"], f"file_storage/{path}", f"metadata/{path}.json"):
        assert not wrapper.file_info(leftover)["exists"], leftover
    # Имя свободно, блокировка снята, индексной записи нет.
    assert wrapper.conflicts(file_id, source, name) == {
        "names_taken": [],
        "files_locked": [],
        "files_not_found": [file_id],
    }
    # Токен аннулирован откатом.
    assert gateway.check(token, CONTENT).json() == {"code": "token_invalid"}


def test_name_taken(gateway: Gateway) -> None:
    source = unique_source()
    holder, token = create_upload(gateway, source)
    assert gateway.upload(token, CONTENT).status_code == 204
    assert gateway.wait_until_final(holder) == "completed"

    operation_id = gateway.issue_id()
    refused = gateway.post("/uploads", json=upload_body(operation_id, source))
    assert refused.status_code == 409
    assert refused.json() == {
        "code": "conflicts",
        "conflicts": {
            "names_taken": [{"source": "/".join(source), "name": "фото.jpg"}],
            "files_locked": [],
            "files_not_found": [],
        },
    }
    assert gateway.get(f"/operations/{operation_id}").status_code == 404

    # Отказ операцию не создал, и выданный id годится для новой попытки.
    retry = gateway.post("/uploads", json=upload_body(operation_id, source, name="другое.jpg"))
    assert retry.status_code == 201, retry.text


def test_aborted_transfer(gateway: Gateway, wrapper: Wrapper) -> None:
    operation_id, token = create_upload(gateway, unique_source())

    def broken() -> Iterator[bytes]:
        yield CONTENT[: len(CONTENT) // 2]
        raise Disconnected

    with pytest.raises(Disconnected):
        gateway.upload(token, CONTENT, broken())
    assert_rolled_back(gateway, wrapper, operation_id, token, "disconnected")


def test_hash_mismatch(gateway: Gateway, wrapper: Wrapper) -> None:
    operation_id, token = create_upload(gateway, unique_source())

    # Тот же размер, другое содержимое.
    response = gateway.upload(token, bytes(len(CONTENT)))
    assert response.status_code == 400
    assert response.json() == {"code": "transfer_aborted", "reason": "hash_mismatch"}
    assert_rolled_back(gateway, wrapper, operation_id, token, "hash_mismatch")


def test_token_reuse(gateway: Gateway, wrapper: Wrapper) -> None:
    """Проверка токена прошла, но тело до обертки не дошло. Повтор с тем же токеном
    отклоняется, загрузку откатывает крайний срок «загружается»."""
    operation_id, token = create_upload(gateway, unique_source())
    assert gateway.check(token, CONTENT).status_code == 200

    reused = gateway.upload(token, CONTENT)
    assert reused.status_code == 401
    assert reused.json() == {"code": "token_invalid"}

    wait_past_deadline(wrapper, operation_id)
    assert_rolled_back(gateway, wrapper, operation_id, token, None)


def test_token_ttl_expired(gateway: Gateway, wrapper: Wrapper) -> None:
    operation_id, token = create_upload(gateway, unique_source())
    wait_past_deadline(wrapper, operation_id)

    # Просроченный токен не действует, даже если откат по крайнему сроку еще не прошел.
    expired = gateway.upload(token, CONTENT)
    assert expired.status_code == 401
    assert expired.json() == {"code": "token_invalid"}
    assert_rolled_back(gateway, wrapper, operation_id, token, None)
