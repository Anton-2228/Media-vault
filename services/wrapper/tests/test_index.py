import uuid

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import NullPool, create_engine, text


def entry(**overrides) -> dict:
    client_id = str(uuid.uuid4())
    source = f"telegram/{uuid.uuid4()}"
    return {
        "file_id": str(uuid.uuid4()),
        "source": source,
        "name": "photo.jpg",
        "extension": "jpg",
        "file_path": f"file_storage/{source}/photo.jpg",
        "metadata_path": f"metadata/{source}/photo.jpg.json",
        "size": 5,
        "sha256": "ab" * 32,
        "added_by": client_id,
        "modified_by": client_id,
        "added_at": "2026-12-12T10:00:00Z",
        "modified_at": "2026-12-12T10:00:00Z",
    } | overrides


def row(operation_id: str, change_type: str = "added") -> dict:
    return {
        "operation_id": operation_id,
        "change_type": change_type,
        "client_id": str(uuid.uuid4()),
        "changed_at": "2026-12-12T10:00:00Z",
    }


def step(number: int, state: str = "created") -> dict:
    return {"id": str(uuid.uuid4()), "number": number, "expected_state": state}


def upsert(client: TestClient, operation: dict, body: dict):
    return client.post(f"/operations/{operation['id']}/index-entries", json=body)


def delete(client: TestClient, operation: dict, body: dict):
    return client.post(f"/operations/{operation['id']}/index-entries/delete", json=body)


def steps(client: TestClient, operation: dict) -> list[int]:
    return [step["number"] for step in client.get(f"/operations/{operation['id']}/steps").json()]


@pytest.fixture
def index(database_url: str):
    """Чтение индекса напрямую из базы: историю файла поиск по индексу не отдает."""
    engine = create_engine(database_url, poolclass=NullPool)

    class Index:
        @staticmethod
        def entry(file_id: str) -> dict | None:
            with engine.connect() as connection:
                found = connection.execute(
                    text("SELECT size, modified_by FROM metadata_index WHERE file_id = :id"),
                    {"id": file_id},
                ).one_or_none()
            return found and found._asdict()

        @staticmethod
        def history(file_id: str) -> set[str]:
            with engine.connect() as connection:
                return {
                    str(operation_id)
                    for operation_id in connection.scalars(
                        text("SELECT operation_id FROM file_history WHERE file_id = :id"),
                        {"id": file_id},
                    )
                }

    yield Index
    engine.dispose()


def test_upsert_sets_the_entry_its_history_and_the_step(client: TestClient, operation: dict, index):
    body = {"step": step(1), "entry": entry(), "history": [row(operation["id"])]}

    response = upsert(client, operation, body)

    assert response.status_code == 201
    assert response.json()["id"] == body["step"]["id"]
    assert index.entry(body["entry"]["file_id"])["size"] == 5
    assert index.history(body["entry"]["file_id"]) == {operation["id"]}
    assert steps(client, operation) == [1]


def test_repeated_upsert_returns_the_step_and_changes_nothing(
    client: TestClient, operation: dict, index
):
    body = {"step": step(1), "entry": entry(), "history": [row(operation["id"])]}
    upsert(client, operation, body)

    repeat = upsert(client, operation, body | {"entry": body["entry"] | {"size": 7}})

    assert repeat.status_code == 200
    assert index.entry(body["entry"]["file_id"])["size"] == 5
    assert steps(client, operation) == [1]


@pytest.mark.parametrize(
    ("number", "state", "reason"),
    [(2, "created", "number_not_next"), (1, "processing", "state_mismatch")],
)
def test_refused_index_change_leaves_index_history_and_steps_as_they_were(
    client: TestClient, operation: dict, index, number: int, state: str, reason: str
):
    body = {"step": step(number, state), "entry": entry(), "history": [row(operation["id"])]}

    upsert_response = upsert(client, operation, body)
    delete_response = delete(
        client, operation, {"step": step(number, state), "file_id": str(uuid.uuid4())}
    )

    assert upsert_response.status_code == 409
    assert upsert_response.json()["reason"] == reason
    assert delete_response.json()["reason"] == reason
    assert index.entry(body["entry"]["file_id"]) is None
    assert index.history(body["entry"]["file_id"]) == set()
    assert steps(client, operation) == []


def test_refused_delete_leaves_the_entry(client: TestClient, operation: dict, index):
    body = {"step": step(1), "entry": entry(), "history": [row(operation["id"])]}
    upsert(client, operation, body)

    response = delete(client, operation, {"step": step(3), "file_id": body["entry"]["file_id"]})

    assert response.json()["reason"] == "number_not_next"
    assert index.entry(body["entry"]["file_id"]) is not None
    assert steps(client, operation) == [1]


def test_entry_with_the_source_and_name_of_another_file_is_refused(
    client: TestClient, operation: dict, index
):
    first = entry()
    second = entry(source=first["source"], name=first["name"])
    upsert(client, operation, {"step": step(1), "entry": first, "history": []})

    response = upsert(
        client, operation, {"step": step(2), "entry": second, "history": [row(operation["id"])]}
    )

    assert response.status_code == 409
    assert response.json()["reason"] == "name_taken"
    assert response.json()["operation"]["id"] == operation["id"]
    assert index.entry(second["file_id"]) is None
    assert index.history(second["file_id"]) == set()
    assert steps(client, operation) == [1]


def test_upsert_of_the_same_history_row_does_not_duplicate_it(
    client: TestClient, operation: dict, index
):
    file, history = entry(), [row(operation["id"])]
    upsert(client, operation, {"step": step(1), "entry": file, "history": history})

    response = upsert(
        client, operation, {"step": step(2), "entry": file | {"size": 7}, "history": history}
    )

    assert response.status_code == 201
    assert index.entry(file["file_id"])["size"] == 7
    assert index.history(file["file_id"]) == {operation["id"]}


def test_upsert_restores_the_history_of_the_previous_json(
    client: TestClient, operation: dict, index
):
    """Откат изменения: запись и история возвращаются к прежнему json, строки отката нет."""
    earlier = str(uuid.uuid4())
    previous = entry(size=5)
    changed = previous | {"size": 7, "modified_by": str(uuid.uuid4())}
    upsert(client, operation, {"step": step(1), "entry": previous, "history": [row(earlier)]})
    upsert(
        client,
        operation,
        {
            "step": step(2),
            "entry": changed,
            "history": [row(earlier), row(operation["id"], "metadata_change")],
        },
    )

    upsert(client, operation, {"step": step(3), "entry": previous, "history": [row(earlier)]})

    assert index.entry(previous["file_id"]) == {
        "size": 5,
        "modified_by": uuid.UUID(previous["modified_by"]),
    }
    assert index.history(previous["file_id"]) == {earlier}


def test_delete_removes_the_entry_with_its_history_and_a_repeat_is_harmless(
    client: TestClient, operation: dict, index
):
    file = entry()
    upsert(client, operation, {"step": step(1), "entry": file, "history": [row(operation["id"])]})
    first = {"step": step(2), "file_id": file["file_id"]}

    responses = [
        delete(client, operation, first),
        delete(client, operation, first),
        delete(client, operation, {"step": step(3), "file_id": file["file_id"]}),
    ]

    assert [response.status_code for response in responses] == [201, 200, 201]
    assert index.entry(file["file_id"]) is None
    assert index.history(file["file_id"]) == set()
    assert steps(client, operation) == [1, 2, 3]


def test_list_metadata_files_returns_only_json_inside_metadata(client: TestClient, storage_root):
    prefix = f"scan-{uuid.uuid4()}"
    expected = [
        f"metadata/{prefix}/phone/2026/01/clip.mp4.json",
        f"metadata/{prefix}/telegram/chat/photo.jpg.json",
    ]
    excluded = [
        f"metadata/{prefix}/phone/readme.txt",
        f"file_storage/{prefix}/telegram/chat/photo.jpg",
        f"trash/op-1/metadata/{prefix}/telegram/chat/old.jpg.json",
        f"temp/op-2/{prefix}/photo.jpg.json",
    ]
    for rel in (*expected, *excluded):
        path = storage_root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"{}")

    response = client.get("/storage/metadata-files")

    assert response.status_code == 200
    paths = response.json()["paths"]
    assert [path for path in paths if prefix in path] == expected
    assert all(path.startswith("metadata/") and path.endswith(".json") for path in paths)


def test_create_index_entry_without_step_creates_repeats_and_refuses_conflicts(
    client: TestClient, index
):
    first = entry()
    op_id = str(uuid.uuid4())
    body = {"entry": first, "history": [row(op_id)]}

    created = client.post("/index/entries", json=body)
    repeated = client.post("/index/entries", json=body)

    assert created.status_code == 201
    assert repeated.status_code == 200
    assert index.entry(first["file_id"])["size"] == 5
    assert index.history(first["file_id"]) == {op_id}

    # Другой файл с той же парой «источник + имя» — отказ, индекс не изменен.
    same_name = entry(source=first["source"], name=first["name"])
    conflict = client.post("/index/entries", json={"entry": same_name, "history": [row(op_id)]})
    assert conflict.status_code == 409
    assert conflict.json() == {"code": "refused", "reason": "name_taken", "operation": None}
    assert index.entry(same_name["file_id"]) is None
    assert index.history(same_name["file_id"]) == set()

    # Тот же file_id с другим путем — тоже отказ, прежняя запись не изменена.
    moved = first | {"name": "other.jpg"}
    moved_conflict = client.post("/index/entries", json={"entry": moved, "history": []})
    assert moved_conflict.status_code == 409
    assert moved_conflict.json()["reason"] == "name_taken"
    assert index.entry(first["file_id"])["size"] == 5


def test_clear_index_empties_index_and_history_leaving_operations_and_reservations(
    client: TestClient, database_url: str, index
):
    client_id = str(uuid.uuid4())
    op_id = str(uuid.uuid4())
    client.post(
        "/issued-ids",
        json={"id": op_id, "client_id": client_id, "expires_at": "2099-01-01T00:00:00Z"},
    )
    created = client.post(
        "/operations",
        json={
            "id": op_id,
            "type": "upload",
            "params": {},
            "client_id": client_id,
            "client_name": "сборщик",
            "deadline": "2099-01-01T00:00:00Z",
            "reserve_names": [{"source": "telegram/chat", "name": "reserved.jpg"}],
            "lock_new_files": [str(uuid.uuid4())],
        },
    )
    assert created.status_code == 201

    file = entry()
    client.post("/index/entries", json={"entry": file, "history": [row(op_id)]})
    assert client.get("/index/status").json() == {"empty": False, "rebuilding": False}

    cleared = client.post("/index/clear")
    assert cleared.status_code == 204
    assert client.get("/index/status").json() == {"empty": True, "rebuilding": False}
    assert index.entry(file["file_id"]) is None
    assert index.history(file["file_id"]) == set()

    # Операция и ее резервирование остались на месте.
    assert client.get(f"/operations/{op_id}").status_code == 200
    engine = create_engine(database_url, poolclass=NullPool)
    with engine.connect() as connection:
        reservations = connection.scalar(
            text("SELECT count(*) FROM name_reservations WHERE operation_id = :id"),
            {"id": op_id},
        )
    engine.dispose()
    assert reservations == 1


def test_index_rebuild_blocks_operation_creation_until_finished(client: TestClient, index):
    file = entry()
    client.post("/index/entries", json={"entry": file, "history": []})

    started = client.post("/index/rebuild/start", json={"clear": True})
    assert started.status_code == 200
    assert started.json() == {"empty": True, "rebuilding": True}
    assert index.entry(file["file_id"]) is None

    # Выданный id при отказе не расходуется.
    client_id = str(uuid.uuid4())
    op_id = str(uuid.uuid4())
    client.post(
        "/issued-ids",
        json={"id": op_id, "client_id": client_id, "expires_at": "2099-01-01T00:00:00Z"},
    )
    upload_body = {
        "id": op_id,
        "type": "upload",
        "params": {},
        "client_id": client_id,
        "client_name": "сборщик",
        "deadline": "2099-01-01T00:00:00Z",
    }
    refused_upload = client.post("/operations", json=upload_body)
    assert refused_upload.status_code == 409
    assert refused_upload.json() == {
        "code": "refused",
        "reason": "index_rebuilding",
        "operation": None,
    }

    refused_read = client.post(
        "/operations",
        json={
            "id": str(uuid.uuid4()),
            "type": "metadata_query",
            "params": {},
            "client_id": client_id,
            "client_name": "сборщик",
            "deadline": "2099-01-01T00:00:00Z",
        },
    )
    assert refused_read.status_code == 409
    assert refused_read.json()["reason"] == "index_rebuilding"

    finished = client.post("/index/rebuild/finish")
    assert finished.status_code == 200
    assert finished.json() == {"empty": True, "rebuilding": False}

    # После окончания сканирования тот же выданный id проходит.
    created = client.post("/operations", json=upload_body)
    assert created.status_code == 201
