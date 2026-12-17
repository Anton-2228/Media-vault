import uuid

import pytest
from conftest import issue, new_operation, walk
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from sqlalchemy import NullPool, create_engine, text


def upload(name: dict | None = None, **overrides) -> dict:
    """Тело создания загрузки: резервирует имя и блокирует id нового файла."""
    defaults = {
        "type": "upload",
        "reserve_names": [name or new_name()],
        "lock_new_files": [str(uuid.uuid4())],
    }
    return new_operation(**defaults | overrides)


def new_name() -> dict:
    return {"source": f"telegram/{uuid.uuid4()}", "name": "photo.jpg"}


def create(client: TestClient, body: dict):
    return client.post("/operations", json=body)


def issue_and_create(client: TestClient, body: dict):
    assert issue(client, body).status_code == 201
    return create(client, body)


@pytest.fixture
def indexed(database_url: str):
    """Добавляет индексную запись напрямую: примитиву 7 нужна операция, которая ее запишет."""
    engine = create_engine(database_url, poolclass=NullPool)

    def add(name: dict | None = None) -> tuple[str, dict]:
        file_id, name = str(uuid.uuid4()), name or new_name()
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO metadata_index VALUES (:file_id, :source, :name, 'jpg', "
                    "'file_storage/x', 'metadata/x.json', 1, 'hash', :client, :client, "
                    "now(), now())"
                ),
                {"file_id": file_id, "client": str(uuid.uuid4())} | name,
            )
        return file_id, name

    yield add
    engine.dispose()


def refusal(response) -> dict:
    assert response.status_code == 409
    return response.json()


def test_issued_id_is_recorded_and_a_repeat_returns_it(client: TestClient):
    body = new_operation()

    first = issue(client, body)
    repeat = issue(client, body, "2031-01-01T00:00:00Z")

    assert (first.status_code, repeat.status_code) == (201, 200)
    assert repeat.json() == first.json()
    assert refusal(issue(client, body | {"client_id": str(uuid.uuid4())}))["reason"] == "id_taken"


def test_upload_with_an_issued_id_is_created_and_a_repeat_returns_it(client: TestClient):
    body = upload()

    created = issue_and_create(client, body)
    # Выданный id уже израсходован: повтор отвечает операцией, а не отказом «не выдан».
    repeat = create(client, body | {"reserve_names": [new_name()]})

    assert (created.status_code, repeat.status_code) == (201, 200)
    assert repeat.json() == created.json()


@pytest.mark.parametrize("problem", ["not issued", "issued to another client", "expired"])
def test_mutating_operation_without_a_valid_issued_id_is_refused(client: TestClient, problem):
    body = upload()
    if problem == "issued to another client":
        issue(client, body | {"client_id": str(uuid.uuid4())})
    elif problem == "expired":
        issue(client, body, expires_at="2020-01-01T00:00:00Z")

    response = create(client, body)

    assert refusal(response) == {"code": "refused", "reason": "id_not_issued", "operation": None}
    assert client.get(f"/operations/{body['id']}").status_code == 404


def test_expired_ids_are_deleted_and_valid_ones_stay(client: TestClient):
    expired, valid = upload(), upload()
    issue(client, expired, expires_at="2020-01-01T00:00:00Z")
    issue(client, valid)

    first = client.post("/issued-ids/delete-expired").json()["deleted"]
    second = client.post("/issued-ids/delete-expired").json()["deleted"]

    assert (first >= 1, second) == (True, 0)
    assert create(client, valid).status_code == 201


@pytest.mark.parametrize("_", ATTEMPTS)
def test_of_two_concurrent_uploads_of_one_name_one_is_created(client: TestClient, _):
    name = new_name()
    bodies = [upload(name), upload(name)]
    for body in bodies:
        issue(client, body)

    responses = race(*[lambda body=body: create(client, body) for body in bodies])

    created, refused = sorted(responses, key=lambda response: response.status_code)
    assert (created.status_code, refused.status_code) == (201, 409)
    assert refused.json()["conflicts"] == {
        "names_taken": [name],
        "files_locked": [],
        "files_not_found": [],
    }


def test_upload_of_a_name_already_in_the_index_is_refused(client: TestClient, indexed):
    _, name = indexed()

    response = issue_and_create(client, upload(name))

    assert refusal(response)["conflicts"]["names_taken"] == [name]


# Имя нового файла и имя, которое с ним не уживется в дереве директорий. `{root}` — случайное.
PATH_CONFLICTS = {
    "file in place of the source": (("{root}/2024", "x.jpg"), ("{root}", "2024")),
    "file in place of a parent of the source": (("{root}/2024/05/01", "x.jpg"), ("{root}", "2024")),
    "source in place of the file": (("{root}", "2024"), ("{root}/2024", "x.jpg")),
    "subsource in place of the file": (("{root}", "2024"), ("{root}/2024/05", "x.jpg")),
    "json in place of the source": (("{root}/a.json", "b"), ("{root}", "a")),
    "source in place of the json": (("{root}", "a"), ("{root}/a.json", "b")),
    "subsource in place of the json": (("{root}", "a"), ("{root}/a.json/c", "b")),
}


@pytest.mark.parametrize("holder", ["index", "reservation"])
@pytest.mark.parametrize(("new", "taken"), PATH_CONFLICTS.values(), ids=PATH_CONFLICTS)
def test_path_that_would_be_both_a_file_and_a_directory_is_refused(
    client: TestClient, indexed, new: tuple, taken: tuple, holder: str
):
    root = str(uuid.uuid4())
    new, taken = (
        {"source": source.format(root=root), "name": name} for source, name in (new, taken)
    )
    if holder == "index":
        indexed(taken)
    else:
        assert issue_and_create(client, upload(taken)).status_code == 201
    body = upload(new)

    response = issue_and_create(client, body)

    assert refusal(response)["conflicts"] == {
        "names_taken": [taken],
        "files_locked": [],
        "files_not_found": [],
    }
    # Ничего не создано, и выданный id годится для другого имени.
    assert create(client, body | {"reserve_names": [new_name()]}).status_code == 201


def test_similar_paths_do_not_conflict(client: TestClient, indexed):
    root = str(uuid.uuid4())
    for source, name in [
        (root, "2024"),
        (f"{root}/2024b", "x.jpg"),
        (f"{root}/aXb", "x.jpg"),
        (f"{root}/a.json2", "x.jpg"),
    ]:
        indexed({"source": source, "name": name})

    for source, name in [
        (root, "2024.jpg"),
        (root, "x.jpg"),
        (f"{root}/2024c", "2024"),
        # «_» — обычный символ, а не образец LIKE.
        (root, "a_b"),
        (root, "a"),
    ]:
        created = issue_and_create(client, upload({"source": source, "name": name}))
        assert created.status_code == 201, (source, name, created.json())


@pytest.mark.parametrize("_", ATTEMPTS)
def test_of_two_concurrent_operations_locking_one_file_one_is_created(
    client: TestClient, indexed, _
):
    file_id, _name = indexed()
    bodies = [new_operation(type="metadata_change", lock_existing_files=[file_id])] * 2
    bodies = [body | {"id": str(uuid.uuid4())} for body in bodies]
    for body in bodies:
        issue(client, body)

    responses = race(*[lambda body=body: create(client, body) for body in bodies])

    created, refused = sorted(responses, key=lambda response: response.status_code)
    assert (created.status_code, refused.status_code) == (201, 409)
    assert refused.json()["conflicts"]["files_locked"] == [file_id]


def test_operation_over_a_list_with_a_locked_and_a_missing_file_is_not_created(
    client: TestClient, indexed
):
    free, locked = indexed()[0], indexed()[0]
    missing = str(uuid.uuid4())
    issue_and_create(client, new_operation(type="replace", lock_existing_files=[locked]))
    body = new_operation(type="delete", lock_existing_files=[free, locked, missing])

    response = issue_and_create(client, body)

    assert refusal(response)["conflicts"] == {
        "names_taken": [],
        "files_locked": [locked],
        "files_not_found": [missing],
    }
    assert client.get(f"/operations/{body['id']}").status_code == 404
    # Свободный файл из списка не остался заблокированным.
    other = new_operation(type="replace", lock_existing_files=[free])
    assert issue_and_create(client, other).status_code == 201


def test_issued_id_stays_valid_after_a_refusal_for_another_reason(client: TestClient, indexed):
    _, taken = indexed()
    body = upload(taken)

    assert issue_and_create(client, body).status_code == 409
    response = create(client, body | {"reserve_names": [new_name()]})

    assert response.status_code == 201


FINISHING_PATHS = [
    ["uploading", "processing", "processed", "completed"],
    ["rolling_back", "rolled_back"],
    ["uploading", "processing", "processing_failed", "rolling_back", "steps_rolled_back"]
    + ["rolled_back"],
]


@pytest.mark.parametrize("path", FINISHING_PATHS)
def test_finished_operation_frees_its_name_and_file(client: TestClient, path: list[str]):
    body = upload()
    operation = issue_and_create(client, body).json()

    walk(client, operation, *path)

    next_one = upload(body["reserve_names"][0], lock_new_files=body["lock_new_files"])
    assert issue_and_create(client, next_one).status_code == 201


@pytest.mark.parametrize("path", FINISHING_PATHS)
def test_refused_finish_keeps_the_name_and_file(client: TestClient, path: list[str]):
    body = upload()
    operation = walk(client, issue_and_create(client, body).json(), *path[:-1])
    endpoint = "complete" if path[-1] == "completed" else "roll-back"

    response = client.post(
        f"/operations/{operation['id']}/{endpoint}",
        json={"expected_state": operation["state"], "expected_version": 0},
    )

    assert refusal(response)["reason"] == "version_mismatch"
    next_one = upload(body["reserve_names"][0], lock_new_files=body["lock_new_files"])
    assert refusal(issue_and_create(client, next_one))["conflicts"] == {
        "names_taken": [body["reserve_names"][0]],
        "files_locked": body["lock_new_files"],
        "files_not_found": [],
    }


def test_completion_outside_the_state_machine_is_refused(client: TestClient):
    """Загрузку нельзя завершить, минуя обработку: имя и файл остаются за ней."""
    operation = issue_and_create(client, upload()).json()

    response = client.post(
        f"/operations/{operation['id']}/complete",
        json={"expected_state": "created", "expected_version": 1},
    )

    assert refusal(response) == {
        "code": "refused",
        "reason": "transition_not_allowed",
        "operation": operation,
    }
