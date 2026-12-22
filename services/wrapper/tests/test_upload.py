import asyncio
import hashlib
import json
import tracemalloc
import uuid
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import quote

import httpx2 as httpx
import pytest
from conftest import RecordingReporter
from fastapi import FastAPI
from fastapi.testclient import TestClient

from wrapper.access_client import (
    AbortReason,
    HttpTransferReporter,
    TransferAction,
    TransferResult,
)
from wrapper.database.postgres import PostgresDatabase
from wrapper.main import create_app
from wrapper.storage.local import PARTIAL_DIRECTORY, LocalDiskStorage

NAME = "фото 1.jpg"


def upload_headers(operation_id: uuid.UUID, size: int, sha256: str, **overrides) -> dict:
    """Заголовки, которые gateway поставит по ответу сервиса доступа на проверку токена."""
    return {
        "X-Operation-Id": str(operation_id),
        "X-Transfer-Action": "upload",
        "X-Transfer-Path": quote(f"temp/{operation_id}/{NAME}"),
        "X-Transfer-Size": str(size),
        "X-Transfer-Sha256": sha256,
    } | overrides


def upload(client: TestClient, operation_id: uuid.UUID, body: bytes, declared: bytes):
    """Отправить `body`, заявив размер и хеш `declared`."""
    headers = upload_headers(operation_id, len(declared), hashlib.sha256(declared).hexdigest())
    return client.put("/transfers/upload", content=body, headers=headers)


def assert_nothing_kept(storage_root: Path, operation_id: uuid.UUID) -> None:
    assert not (storage_root / f"temp/{operation_id}/{NAME}").exists()
    assert list((storage_root / PARTIAL_DIRECTORY).glob("*")) == []


def test_body_with_the_declared_size_and_hash_is_stored_and_reported(
    client: TestClient, storage_root: Path, reporter: RecordingReporter
):
    operation_id = uuid.uuid4()

    response = upload(client, operation_id, b"photo", declared=b"photo")

    assert response.status_code == 204
    assert (storage_root / f"temp/{operation_id}/{NAME}").read_bytes() == b"photo"
    assert reporter.about(operation_id) == [
        (operation_id, "upload", TransferResult.COMPLETED, None, None)
    ]


@pytest.mark.parametrize(
    ("body", "declared", "status", "reason"),
    [
        (b"phot", b"photo", 400, AbortReason.TOO_SHORT),
        (b"photo!", b"photo", 413, AbortReason.TOO_LONG),
        (b"PHOTO", b"photo", 400, AbortReason.HASH_MISMATCH),
    ],
)
def test_body_that_differs_from_the_declared_one_is_not_kept_and_reported_aborted(
    client: TestClient,
    storage_root: Path,
    reporter: RecordingReporter,
    body: bytes,
    declared: bytes,
    status: int,
    reason: AbortReason,
):
    operation_id = uuid.uuid4()

    response = upload(client, operation_id, body, declared)

    assert response.status_code == status
    assert response.json() == {"code": "transfer_aborted", "reason": reason}
    assert_nothing_kept(storage_root, operation_id)
    assert reporter.about(operation_id) == [
        (operation_id, "upload", TransferResult.ABORTED, reason, None)
    ]


@pytest.mark.parametrize(
    "override",
    [
        {"X-Transfer-Path": "temp/{other}/photo.jpg"},
        {"X-Transfer-Path": "file_storage/{operation}/photo.jpg"},
        {"X-Transfer-Path": "temp/{operation}/../photo.jpg"},
        {"X-Transfer-Path": "temp/{operation}"},
        {"X-Transfer-Path": "temp/{operation}/%FF.jpg"},
        {"X-Transfer-Action": "download"},
        {"X-Transfer-Size": "-1"},
        {"X-Transfer-Sha256": "abc"},
    ],
)
def test_headers_that_do_not_describe_an_upload_are_rejected(
    client: TestClient, reporter: RecordingReporter, override: dict
):
    operation_id = uuid.uuid4()
    values = {"operation": operation_id, "other": uuid.uuid4()}
    override = {key: value.format(**values) for key, value in override.items()}
    headers = upload_headers(operation_id, 5, hashlib.sha256(b"photo").hexdigest(), **override)

    response = client.put("/transfers/upload", content=b"photo", headers=headers)

    assert response.status_code == 422
    assert reporter.about(operation_id) == []


def test_unavailable_storage_gives_storage_unavailable_and_is_reported_aborted(
    database_url: str, tmp_path: Path
):
    reporter = RecordingReporter()
    storage = LocalDiskStorage(tmp_path / "not-mounted")
    operation_id = uuid.uuid4()

    with TestClient(create_app(PostgresDatabase(database_url), storage, reporter)) as client:
        response = upload(client, operation_id, b"photo", declared=b"photo")

    assert (response.status_code, response.json()) == (503, {"code": "storage_unavailable"})
    assert reporter.messages == [
        (operation_id, "upload", TransferResult.ABORTED, AbortReason.STORAGE_FAILED, None)
    ]


def send_directly(app: FastAPI, headers: dict, chunks: Iterator[bytes], disconnect: bool) -> None:
    """Отправить запрос прямо в ASGI-приложение, отдавая тело по частям по мере чтения.

    Тестовый клиент читает тело в память целиком и не умеет обрывать соединение.
    """

    async def receive() -> dict:
        chunk = next(chunks, None)
        if chunk is not None:
            return {"type": "http.request", "body": chunk, "more_body": True}
        if disconnect:
            return {"type": "http.disconnect"}
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict) -> None:
        pass

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "PUT",
        "scheme": "http",
        "path": "/transfers/upload",
        "raw_path": b"/transfers/upload",
        "query_string": b"",
        "root_path": "",
        "headers": [(key.lower().encode(), value.encode()) for key, value in headers.items()],
        "client": ("127.0.0.1", 50000),
        "server": ("wrapper", 8000),
    }
    asyncio.run(app(scope, receive, send))


def test_broken_connection_is_not_kept_and_reported_aborted(database_url: str, tmp_path: Path):
    reporter = RecordingReporter()
    app = create_app(PostgresDatabase(database_url), LocalDiskStorage(tmp_path), reporter)
    operation_id = uuid.uuid4()
    headers = upload_headers(operation_id, 10, hashlib.sha256(b"photo body").hexdigest())

    send_directly(app, headers, iter([b"photo"]), disconnect=True)

    assert_nothing_kept(tmp_path, operation_id)
    assert reporter.messages == [
        (operation_id, "upload", TransferResult.ABORTED, AbortReason.DISCONNECTED, None)
    ]


def test_memory_does_not_grow_with_the_file_size(database_url: str, tmp_path: Path):
    chunk, count = b"\0" * 2**20, 64
    digest = hashlib.sha256()
    for _ in range(count):
        digest.update(chunk)
    reporter = RecordingReporter()
    app = create_app(PostgresDatabase(database_url), LocalDiskStorage(tmp_path), reporter)
    operation_id = uuid.uuid4()
    headers = upload_headers(operation_id, len(chunk) * count, digest.hexdigest())

    tracemalloc.start()
    try:
        # Каждый кусок — новый объект: иначе буферизация тела не заняла бы лишней памяти.
        chunks = (bytes(len(chunk)) for _ in range(count))
        send_directly(app, headers, chunks, disconnect=False)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()

    assert reporter.messages[0][2] == TransferResult.COMPLETED
    assert (tmp_path / f"temp/{operation_id}/{NAME}").stat().st_size == len(chunk) * count
    # Файл в 64 МБ, а в памяти одновременно лишь несколько кусков тела.
    assert peak < 8 * len(chunk)


def test_http_reporter_posts_the_result_to_access():
    requests: list[httpx.Request] = []

    def access(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(204)

    client = httpx.AsyncClient(base_url="http://access:8000", transport=httpx.MockTransport(access))
    operation_id = uuid.uuid4()

    asyncio.run(
        HttpTransferReporter(client).report(
            operation_id, TransferAction.UPLOAD, TransferResult.ABORTED, AbortReason.TOO_SHORT
        )
    )

    assert [str(request.url) for request in requests] == [
        f"http://access:8000/transfers/{operation_id}/result"
    ]
    assert json.loads(requests[0].content) == {
        "action": "upload",
        "result": "aborted",
        "reason": "too_short",
        "file_id": None,
    }


def test_undelivered_result_does_not_fail_the_transfer():
    def access(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    client = httpx.AsyncClient(base_url="http://access:8000", transport=httpx.MockTransport(access))

    asyncio.run(
        HttpTransferReporter(client).report(
            uuid.uuid4(), TransferAction.UPLOAD, TransferResult.COMPLETED
        )
    )
