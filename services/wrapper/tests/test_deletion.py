"""Создание операции удаления: блокировки списка файлов и резервирования их имен из индекса."""

import uuid

import pytest
from conftest import issue, new_operation, walk
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from test_creation import create, issue_and_create, refusal, upload
from test_downloads import download, start_download


def deletion(*file_ids: str) -> dict:
    return new_operation(
        type="delete", lock_existing_files=list(file_ids), reserve_existing_names=True
    )


def delete_from_index(client: TestClient, operation: dict, file_id: str) -> None:
    """Шаг удаления индексной записи, как его пишет сервис обработки."""
    step = {"id": str(uuid.uuid4()), "number": 1, "expected_state": "processing", "data": {}}
    response = client.post(
        f"/operations/{operation['id']}/index-entries/delete",
        json={"step": step, "file_id": file_id},
    )
    assert response.status_code in (200, 201), response.json()


def test_names_of_deleted_files_stay_taken_until_the_operation_ends(client: TestClient, indexed):
    (first, first_name), (second, second_name) = indexed(), indexed()
    operation = issue_and_create(client, deletion(first, second))
    assert operation.status_code == 201, operation.json()
    operation = walk(client, operation.json(), "processing")

    for name in (first_name, second_name):
        conflicts = refusal(issue_and_create(client, upload(name)))["conflicts"]
        assert conflicts["names_taken"] == [name]
    # Индексной записи уже нет: имя держит только резервирование.
    delete_from_index(client, operation, first)
    conflicts = refusal(issue_and_create(client, upload(first_name)))["conflicts"]
    assert conflicts["names_taken"] == [first_name]

    walk(client, operation, "processed", "completed")
    assert issue_and_create(client, upload(first_name)).status_code == 201


def test_list_with_a_locked_and_a_missing_file_reserves_and_locks_nothing(
    client: TestClient, indexed
):
    (free, _), (locked, _) = indexed(), indexed()
    missing = str(uuid.uuid4())
    assert issue_and_create(client, deletion(locked)).status_code == 201
    body = deletion(free, locked, missing)

    assert refusal(issue_and_create(client, body))["conflicts"] == {
        "names_taken": [],
        "files_locked": [locked],
        "files_not_found": [missing],
    }
    assert client.get(f"/operations/{body['id']}").status_code == 404
    # Ни блокировки, ни резервирования свободного файла не осталось, выданный id в силе.
    assert create(client, body | {"lock_existing_files": [free]}).status_code == 201


def test_files_whose_paths_other_files_continue_can_be_deleted(client: TestClient, indexed):
    """Имена удаляемых файлов по дереву директорий не проверяются: файлы уже уживаются."""
    root = str(uuid.uuid4())
    file_id, _ = indexed({"source": root, "name": "2024"})
    indexed({"source": f"{root}/2024", "name": "x.jpg"})

    assert issue_and_create(client, deletion(file_id)).status_code == 201


@pytest.mark.parametrize("_", ATTEMPTS)
def test_of_two_concurrent_deletions_of_overlapping_lists_one_is_created(
    client: TestClient, indexed, _
):
    files = [indexed()[0] for _ in range(3)]
    bodies = [deletion(*files[:2]), deletion(*reversed(files[1:]))]
    for body in bodies:
        issue(client, body)

    responses = race(*[lambda body=body: create(client, body) for body in bodies])

    assert sorted(response.status_code for response in responses) == [201, 409]


def test_download_token_during_a_deletion_says_locked_and_after_it_says_deleted(
    client: TestClient, indexed
):
    file_id, _ = indexed()
    _operation, [token] = download(client, str(uuid.uuid4()), file_id)
    operation = walk(client, issue_and_create(client, deletion(file_id)).json(), "processing")
    delete_from_index(client, operation, file_id)

    # Откат еще может вернуть файл.
    assert refusal(start_download(client, token))["reason"] == "file_locked"
    walk(client, operation, "processed", "completed")

    assert refusal(start_download(client, token))["reason"] == "file_not_found"
