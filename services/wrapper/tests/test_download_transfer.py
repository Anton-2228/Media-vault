"""Отдача файла по заголовкам gateway (подшаг 3.2в): поток, конец передачи, результат."""

import asyncio
import tracemalloc
import uuid
from pathlib import Path
from urllib.parse import quote

import pytest
from conftest import RecordingReporter
from fastapi import FastAPI
from fastapi.testclient import TestClient
from test_downloads import download, start_download

from wrapper.access_client import AbortReason, TransferResult
from wrapper.database.postgres import PostgresDatabase
from wrapper.main import create_app
from wrapper.storage.local import CHUNK_SIZE, LocalDiskStorage


def download_headers(operation_id: str, file_id: str, path: str, **overrides) -> dict:
    """Заголовки, которые gateway поставит по ответу сервиса доступа на проверку токена."""
    return {
        "X-Operation-Id": operation_id,
        "X-Transfer-Action": "download",
        "X-Transfer-Path": quote(path),
        "X-Transfer-File-Id": file_id,
    } | overrides


@pytest.fixture
def started(client: TestClient, storage_root: Path, indexed):
    """Файл в хранилище и в индексе и израсходованный токен его скачивания с пределом 1.
    Возвращает заголовки отдачи и функцию, которая пробует занять еще одну передачу."""

    def start(content: bytes, root: Path = storage_root) -> tuple[dict, object]:
        client_id = str(uuid.uuid4())
        file_id, name = indexed()
        path = f"file_storage/{name['source']}/{name['name']}"
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_bytes(content)
        operation, [token, other] = download(client, client_id, file_id, indexed()[0])
        assert start_download(client, token, 1).status_code == 200

        def another_transfer() -> int:
            return start_download(client, other, 1).status_code

        return download_headers(operation["id"], file_id, path), another_transfer

    return start


def test_file_is_streamed_and_its_transfer_finished_and_reported(
    client: TestClient, reporter: RecordingReporter, started
):
    content = "Фото\n".encode() * 100_000
    headers, another_transfer = started(content)
    assert another_transfer() == 409

    response = client.get("/transfers/download", headers=headers)

    assert response.status_code == 200
    assert response.content == content
    operation_id = uuid.UUID(headers["X-Operation-Id"])
    file_id = uuid.UUID(headers["X-Transfer-File-Id"])
    assert reporter.about(operation_id) == [
        (operation_id, "download", TransferResult.COMPLETED, None, file_id)
    ]
    # Конец передачи освободил место в пределе.
    assert another_transfer() == 200


def test_missing_file_is_refused_and_reported_aborted(
    client: TestClient, reporter: RecordingReporter, storage_root: Path, started
):
    headers, another_transfer = started(b"photo")
    (storage_root / headers["X-Transfer-Path"]).unlink()

    response = client.get("/transfers/download", headers=headers)

    assert response.status_code == 409
    assert response.json() == {"code": "storage_refused", "reason": "path_not_found"}
    operation_id = uuid.UUID(headers["X-Operation-Id"])
    assert reporter.about(operation_id) == [
        (
            operation_id,
            "download",
            TransferResult.ABORTED,
            AbortReason.STORAGE_FAILED,
            uuid.UUID(headers["X-Transfer-File-Id"]),
        )
    ]
    assert another_transfer() == 200


@pytest.mark.parametrize(
    "override",
    [
        {"X-Transfer-Action": "upload"},
        {"X-Transfer-Path": "temp/x/photo.jpg"},
        {"X-Transfer-Path": "file_storage/../photo.jpg"},
        {"X-Transfer-File-Id": "photo"},
    ],
)
def test_headers_that_do_not_describe_a_download_are_rejected(
    client: TestClient, reporter: RecordingReporter, override: dict
):
    operation_id = str(uuid.uuid4())
    headers = download_headers(operation_id, str(uuid.uuid4()), "file_storage/a/photo.jpg")

    response = client.get("/transfers/download", headers=headers | override)

    assert response.status_code == 422
    assert reporter.about(operation_id) == []


def receive_directly(app: FastAPI, headers: dict, *, disconnect_after: int | None) -> int:
    """Запросить файл прямо у ASGI-приложения. Получатель отбрасывает куски тела, а после
    `disconnect_after` кусков обрывает соединение, как uvicorn: дальше запись стоит, а
    `receive` отдает `http.disconnect`. Ответ — сколько кусков отправлено."""
    sent = 0
    requested = False
    disconnected = asyncio.Event()

    async def receive() -> dict:
        nonlocal requested
        if not requested:
            # Тело запроса пустое; дальше `receive` ждет обрыва.
            requested = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict) -> None:
        nonlocal sent
        if message["type"] != "http.response.body" or not message["body"]:
            return
        if sent == disconnect_after:
            disconnected.set()
            await asyncio.Event().wait()
        sent += 1

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/transfers/download",
        "raw_path": b"/transfers/download",
        "query_string": b"",
        "root_path": "",
        "headers": [(key.lower().encode(), value.encode()) for key, value in headers.items()],
        "client": ("127.0.0.1", 50000),
        "server": ("wrapper", 8000),
    }
    asyncio.run(app(scope, receive, send))
    return sent


def test_connection_broken_by_the_recipient_is_reported_aborted(
    database_url: str, tmp_path: Path, started
):
    reporter = RecordingReporter()
    app = create_app(PostgresDatabase(database_url), LocalDiskStorage(tmp_path), reporter)
    headers, another_transfer = started(b"\0" * CHUNK_SIZE * 3, tmp_path)

    assert receive_directly(app, headers, disconnect_after=1) == 1

    operation_id = uuid.UUID(headers["X-Operation-Id"])
    assert reporter.messages == [
        (
            operation_id,
            "download",
            TransferResult.ABORTED,
            AbortReason.DISCONNECTED,
            uuid.UUID(headers["X-Transfer-File-Id"]),
        )
    ]
    assert another_transfer() == 200


def test_memory_does_not_grow_with_the_file_size(database_url: str, tmp_path: Path, started):
    count = 64
    reporter = RecordingReporter()
    app = create_app(PostgresDatabase(database_url), LocalDiskStorage(tmp_path), reporter)
    headers, _another_transfer = started(b"\0" * CHUNK_SIZE * count, tmp_path)

    tracemalloc.start()
    try:
        sent = receive_directly(app, headers, disconnect_after=None)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()

    assert sent == count
    assert reporter.messages[0][2] == TransferResult.COMPLETED
    # Файл в 64 МБ, а в памяти одновременно лишь несколько кусков.
    assert peak < 8 * CHUNK_SIZE
