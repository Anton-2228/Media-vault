import hashlib
import json
import os
import time
import uuid
from pathlib import Path

import pytest
from conftest import RecordingReporter, issue, new_operation, walk
from fastapi.testclient import TestClient

from wrapper.database.postgres import PostgresDatabase
from wrapper.main import create_app
from wrapper.storage.local import LocalDiskStorage


def paths(operation: dict) -> dict[str, str]:
    """Пути загрузки, как их выведет из операции сервис обработки файлов."""
    source = f"telegram/{operation['id']}"
    return {
        "temporary": f"temp/{operation['id']}/photo.jpg",
        "file": f"file_storage/{source}/photo.jpg",
        "json": f"metadata/{source}/photo.jpg.json",
        "trash": f"trash/{operation['id']}/file_storage/{source}/photo.jpg",
    }


def action(client: TestClient, operation: dict, name: str, number: int = 1, **body):
    state = body.pop("state", operation["state"])
    return client.post(
        f"/operations/{operation['id']}/files/{name}",
        json={"expected_state": state, "step_number": number} | body,
    )


def put(storage_root: Path, path: str, content: bytes) -> None:
    """Положить файл в хранилище в обход обертки, как это сделает прием файла (шаг 1.5)."""
    (storage_root / path).parent.mkdir(parents=True, exist_ok=True)
    (storage_root / path).write_bytes(content)


def info(client: TestClient, path: str, sha256: bool = False) -> dict:
    response = client.post("/storage/file-info", json={"path": path, "sha256": sha256})
    assert response.status_code == 200
    return response.json()


def test_file_actions_of_a_step_change_the_storage(
    client: TestClient, operation: dict, storage_root: Path
):
    path = paths(operation)
    put(storage_root, path["temporary"], b"photo")
    content = {"system": {"name": "фото.jpg"}, "custom": {}}

    moved = action(client, operation, "move", source=path["temporary"], target=path["file"])
    written = action(client, operation, "write-json", path=path["json"], content=content)
    read = client.post("/storage/read", json={"path": path["json"]})

    assert (moved.status_code, written.status_code) == (204, 204)
    assert info(client, path["temporary"]) == {"exists": False, "size": None, "sha256": None}
    assert info(client, path["file"], sha256=True) == {
        "exists": True,
        "size": 5,
        "sha256": hashlib.sha256(b"photo").hexdigest(),
    }
    assert read.status_code == 200
    assert json.loads(read.content) == content

    deleted = action(client, operation, "delete", path=path["file"])
    directory = action(client, operation, "delete-directory", path=f"temp/{operation['id']}")

    assert (deleted.status_code, directory.status_code) == (204, 204)
    assert not (storage_root / path["file"]).exists()
    assert not (storage_root / f"temp/{operation['id']}").exists()


def test_repeated_json_write_gives_the_same_bytes(
    client: TestClient, operation: dict, storage_root: Path
):
    path = paths(operation)["json"]
    content = {"system": {"name": "фото.jpg", "size": 5}, "custom": {"b": 1, "a": [1.5, None]}}

    action(client, operation, "write-json", path=path, content=content)
    first = (storage_root / path).read_bytes()
    action(client, operation, "write-json", path=path, content=content)

    assert (storage_root / path).read_bytes() == first


def test_file_action_for_an_operation_in_another_state_is_refused(
    client: TestClient, operation: dict, storage_root: Path
):
    path = paths(operation)
    put(storage_root, path["temporary"], b"photo")

    response = action(
        client, operation, "move", state="processing", source=path["temporary"], target=path["file"]
    )

    assert response.status_code == 409
    assert response.json()["reason"] == "state_mismatch"
    assert response.json()["operation"]["state"] == "created"
    assert (storage_root / path["temporary"]).exists()
    assert not (storage_root / path["file"]).exists()


@pytest.mark.parametrize("number", [1, 3])
def test_file_action_for_a_recorded_or_distant_step_is_refused(
    client: TestClient, operation: dict, storage_root: Path, number: int
):
    path = paths(operation)["json"]
    step = {"id": str(uuid.uuid4()), "number": 1, "expected_state": "created"}
    assert client.post(f"/operations/{operation['id']}/steps", json=step).status_code == 201

    response = action(client, operation, "write-json", number, path=path, content={})

    assert response.status_code == 409
    assert response.json()["reason"] == "number_not_next"
    assert not (storage_root / path).exists()


def test_file_action_of_an_unknown_operation_is_not_found(client: TestClient):
    operation = {"id": str(uuid.uuid4()), "state": "processing"}

    response = action(client, operation, "delete", path="file_storage/a/photo.jpg")

    assert (response.status_code, response.json()) == (404, {"code": "not_found"})


def test_storage_refusal_is_not_a_primitive_refusal(
    client: TestClient, operation: dict, storage_root: Path
):
    path = paths(operation)
    put(storage_root, path["file"], b"current")
    put(storage_root, path["trash"], b"previous")

    missing = action(client, operation, "move", source=path["temporary"], target=path["json"])
    taken = action(client, operation, "move", source=path["trash"], target=path["file"])

    assert (missing.status_code, missing.json()) == (
        409,
        {"code": "storage_refused", "reason": "path_not_found"},
    )
    assert taken.json() == {"code": "storage_refused", "reason": "path_exists"}
    assert (storage_root / path["file"]).read_bytes() == b"current"
    read = client.post("/storage/read", json={"path": path["temporary"]})
    assert read.json() == {"code": "storage_refused", "reason": "path_not_found"}


@pytest.mark.parametrize(
    "path",
    [
        "file_storage",
        "file_storage/",
        "file_storage//photo.jpg",
        "file_storage/../trash/photo.jpg",
        "file_storage/./photo.jpg",
        "/file_storage/photo.jpg",
        "other/photo.jpg",
        ".partial/photo.jpg",
        "file_storage/photo\0.jpg",
    ],
)
def test_path_outside_the_layout_is_a_request_error(client: TestClient, operation: dict, path: str):
    responses = [
        action(client, operation, "delete", path=path),
        action(client, operation, "move", source="temp/x/photo.jpg", target=path),
        client.post("/storage/file-info", json={"path": path}),
    ]

    assert [response.status_code for response in responses] == [422, 422, 422]


def test_trash_is_cleaned_only_after_completion(
    client: TestClient, operation: dict, storage_root: Path
):
    trash = paths(operation)["trash"]
    put(storage_root, trash, b"previous")
    clean = f"/operations/{operation['id']}/clean-trash"

    early = client.post(clean)
    assert early.status_code == 409
    assert early.json()["reason"] == "state_mismatch"
    assert (storage_root / trash).exists()

    walk(client, operation, "uploading", "processing", "processed", "completed")

    assert client.post(clean).status_code == 204
    assert client.post(clean).status_code == 204
    assert not (storage_root / f"trash/{operation['id']}").exists()


def test_unavailable_file_storage_gives_storage_unavailable(
    database_url: str, tmp_path: Path, operation: dict
):
    storage = LocalDiskStorage(tmp_path / "not-mounted")
    with TestClient(
        create_app(PostgresDatabase(database_url), storage, RecordingReporter())
    ) as client:
        responses = [
            action(client, operation, "write-json", path=paths(operation)["json"], content={}),
            client.post("/storage/file-info", json={"path": paths(operation)["file"]}),
            client.post("/storage/clean-leftovers", json={"partial_older_than": 60}),
        ]

    for response in responses:
        assert (response.status_code, response.json()) == (503, {"code": "storage_unavailable"})


def upload_in(client: TestClient, *states: str) -> dict:
    body = new_operation(type="upload")
    assert issue(client, body).status_code == 201
    return walk(client, client.post("/operations", json=body).json(), *states)


def test_leftovers_of_finished_operations_and_old_partial_files_are_cleaned(
    client: TestClient, database_url: str, tmp_path: Path
):
    finished = [
        upload_in(client, "rolling_back", "rolled_back")["id"],
        upload_in(client, "uploading", "processing", "processed", "completed")["id"],
    ]
    unfinished = [
        upload_in(client, "uploading")["id"],
        upload_in(client, "uploading", "processing")["id"],
        upload_in(client, "rolling_back")["id"],
        upload_in(client, "rolling_back", "needs_intervention")["id"],
    ]
    # Директория без операции, не id и id не в каноническом виде остаются.
    unknown = [str(uuid.uuid4()), "not-an-operation", finished[0].upper()]
    for name in finished + unfinished + unknown:
        put(tmp_path, f"temp/{name}/photo.jpg", b"photo")
    put(tmp_path, ".partial/old", b"abandoned")
    put(tmp_path, ".partial/young", b"being written")
    hour_ago = time.time() - 3600
    os.utime(tmp_path / ".partial/old", (hour_ago, hour_ago))
    app = create_app(
        PostgresDatabase(database_url), LocalDiskStorage(tmp_path), RecordingReporter()
    )

    with TestClient(app) as isolated:
        clean = [
            isolated.post("/storage/clean-leftovers", json={"partial_older_than": 60})
            for _ in range(2)
        ]
        no_age = isolated.post("/storage/clean-leftovers", json={"partial_older_than": 0})

    assert [response.json() for response in clean] == [
        {"partial_files": 1, "temp_directories": 2},
        {"partial_files": 0, "temp_directories": 0},
    ]
    assert no_age.status_code == 422
    assert sorted(path.name for path in (tmp_path / "temp").iterdir()) == sorted(
        unfinished + unknown
    )
    assert [path.name for path in (tmp_path / ".partial").iterdir()] == ["young"]
