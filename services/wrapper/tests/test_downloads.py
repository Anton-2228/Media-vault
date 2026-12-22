"""Примитив 12 — расход токена скачивания — и предел одновременных передач в примитивах 4 и 12."""

import asyncio
import uuid

import pytest
from conftest import issue, new_operation, walk
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from test_tokens import UPLOAD_DEADLINE, assert_refused, new_token

from wrapper.database.postgres import PostgresDatabase

LIMIT = 10


def download(client: TestClient, client_id: str, *file_ids: str) -> tuple[dict, list[str]]:
    """Скачивание в `created` с токеном на каждый файл. Возвращает операцию и токены."""
    body = new_operation(type="download", client_id=client_id)
    operation = client.post("/operations", json=body).json()
    tokens = [new_token() for _ in file_ids]
    response = client.put(
        f"/operations/{operation['id']}/tokens",
        json={
            "tokens": [{"token": t, "file_id": f} for t, f in zip(tokens, file_ids, strict=True)]
        },
    )
    assert response.status_code == 204
    return operation, tokens


def upload(client: TestClient, client_id: str) -> tuple[dict, str]:
    """Загрузка в `created` с токеном. Возвращает операцию и токен."""
    body = new_operation(type="upload", client_id=client_id)
    issue(client, body)
    operation = client.post("/operations", json=body).json()
    token = new_token()
    client.put(f"/operations/{operation['id']}/tokens", json={"tokens": [token]})
    return operation, token


def start_download(client: TestClient, token: str, limit: int = LIMIT):
    return client.post("/tokens/start-download", json={"token": token, "limit": limit})


def start_upload(client: TestClient, token: str, limit: int = LIMIT):
    return client.post(
        "/tokens/start-upload", json={"token": token, "deadline": UPLOAD_DEADLINE, "limit": limit}
    )


def finish_download(database_url: str, operation: dict, file_id: str) -> None:
    """Конец передачи отмечает отдача файла внутри обертки, поэтому вызов идет мимо API."""

    async def finish() -> None:
        database = PostgresDatabase(database_url)
        try:
            await database.finish_download(uuid.UUID(operation["id"]), uuid.UUID(file_id))
        finally:
            await database.close()

    asyncio.run(finish())


@pytest.fixture
def client_id() -> str:
    """Свой сервис-пользователь у каждого теста: передачи считаются по нему."""
    return str(uuid.uuid4())


def test_download_token_gives_the_operation_and_the_file_path(
    client: TestClient, indexed, client_id: str
):
    file_id, name = indexed()
    operation, [token] = download(client, client_id, file_id)

    response = start_download(client, token)

    assert response.status_code == 200
    assert response.json() == {
        "operation": operation,
        "file_id": file_id,
        "file_path": f"file_storage/{name['source']}/{name['name']}",
    }
    # Операция остается в `created`: ее завершат результаты передач или ttl токенов.
    assert client.get(f"/operations/{operation['id']}").json() == operation
    assert_refused(start_download(client, token), "token_not_found")


@pytest.mark.parametrize("_", ATTEMPTS)
def test_of_two_simultaneous_uses_of_one_download_token_exactly_one_passes(
    client: TestClient, indexed, client_id: str, _
):
    _operation, [token] = download(client, client_id, indexed()[0])

    responses = race(*[lambda: start_download(client, token)] * 2)

    assert sorted(response.status_code for response in responses) == [200, 409]


def test_token_for_a_locked_file_is_refused_and_passes_after_the_lock_is_released(
    client: TestClient, indexed, client_id: str
):
    file_id, _name = indexed()
    _operation, [token] = download(client, client_id, file_id)
    change = new_operation(type="metadata_change", lock_existing_files=[file_id])
    issue(client, change)
    change = client.post("/operations", json=change).json()

    assert_refused(start_download(client, token), "file_locked")
    walk(client, change, "rolling_back", "rolled_back")

    assert start_download(client, token).status_code == 200


def test_token_for_a_file_missing_from_the_index_is_refused(client: TestClient, client_id: str):
    _operation, [token] = download(client, client_id, str(uuid.uuid4()))

    assert_refused(start_download(client, token), "file_not_found")


def test_unused_tokens_do_not_pass_after_the_operation_completes(
    client: TestClient, indexed, client_id: str
):
    operation, [first, second] = download(client, client_id, indexed()[0], indexed()[0])
    start_download(client, first)

    walk(client, operation, "completed")

    assert_refused(start_download(client, second), "token_not_found")


def test_token_past_the_deadline_of_created_is_refused(client: TestClient, indexed, client_id: str):
    body = new_operation(type="download", client_id=client_id, deadline="2020-01-01T00:00:00Z")
    operation = client.post("/operations", json=body).json()
    token = new_token()
    client.put(
        f"/operations/{operation['id']}/tokens",
        json={"tokens": [{"token": token, "file_id": indexed()[0]}]},
    )

    assert_refused(start_download(client, token), "token_expired")


def test_upload_and_download_tokens_do_not_pass_for_each_other(
    client: TestClient, indexed, client_id: str
):
    _download, [download_token] = download(client, client_id, indexed()[0])
    _upload, upload_token = upload(client, client_id)

    assert_refused(start_download(client, upload_token), "token_not_found")
    assert_refused(start_upload(client, download_token), "transition_not_allowed")


@pytest.mark.parametrize("_", ATTEMPTS)
@pytest.mark.parametrize("first", ["upload", "download"])
def test_of_two_simultaneous_transfers_with_room_for_one_exactly_one_passes(
    client: TestClient, indexed, client_id: str, first: str, _
):
    _operation, [token] = download(client, client_id, indexed()[0])
    if first == "upload":
        _operation, other = upload(client, client_id)
        calls = [lambda: start_upload(client, other, 1), lambda: start_download(client, token, 1)]
    else:
        _operation, [other] = download(client, client_id, indexed()[0])
        calls = [lambda t=t: start_download(client, t, 1) for t in (token, other)]

    responses = race(*calls)

    passed, refused = sorted(responses, key=lambda response: response.status_code)
    assert passed.status_code == 200
    assert_refused(refused, "transfer_limit_reached")


def test_refusal_by_the_limit_does_not_spend_the_token_and_a_finished_transfer_frees_room(
    client: TestClient, database_url: str, indexed, client_id: str
):
    file_id = indexed()[0]
    operation, [token] = download(client, client_id, file_id)
    upload_operation, upload_token = upload(client, client_id)
    assert start_download(client, token, 1).status_code == 200

    response = start_upload(client, upload_token, 1)

    assert_refused(response, "transfer_limit_reached")
    assert client.get(f"/operations/{upload_operation['id']}").json() == upload_operation
    finish_download(database_url, operation, file_id)
    assert start_upload(client, upload_token, 1).status_code == 200


def test_transfers_of_other_clients_do_not_count(client: TestClient, indexed, client_id: str):
    _operation, [token] = download(client, client_id, indexed()[0])
    _operation, [other] = download(client, str(uuid.uuid4()), indexed()[0])
    start_download(client, other, 1)

    assert start_download(client, token, 1).status_code == 200


def test_upload_without_a_limit_ignores_transfers_in_progress(
    client: TestClient, indexed, client_id: str
):
    """Пока сервис доступа не передает предел, примитив 4 работает как раньше."""
    _operation, [token] = download(client, client_id, indexed()[0])
    start_download(client, token, 1)
    _operation, upload_token = upload(client, client_id)

    response = client.post(
        "/tokens/start-upload", json={"token": upload_token, "deadline": UPLOAD_DEADLINE}
    )

    assert response.status_code == 200
