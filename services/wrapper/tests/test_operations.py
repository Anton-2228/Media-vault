import uuid

import pytest
from conftest import issue, new_operation, walk
from fastapi.testclient import TestClient
from race import ATTEMPTS, race


def transition(client: TestClient, operation_id: str, state: str, version: int, new_state: str):
    return client.post(
        f"/operations/{operation_id}/transition",
        json={"expected_state": state, "expected_version": version, "new_state": new_state},
    )


def test_created_operation_is_in_created_with_the_given_parameters(client: TestClient):
    body = new_operation()

    response = client.post("/operations", json=body)

    assert response.status_code == 201
    created = response.json()
    assert created["state"] == "created"
    assert created["version"] == 1
    assert created["attempts"] == 0
    assert created["resends"] == 0
    assert created["next_attempt_at"] is None
    assert created["trash_cleaned"] is False
    assert {key: created[key] for key in body} == body
    assert client.get(f"/operations/{body['id']}").json() == created


def test_repeated_creation_returns_the_existing_operation(client: TestClient):
    body = new_operation()
    first = client.post("/operations", json=body)

    # Повтор отличается всем, кроме id и сервиса-пользователя: ничего из него не применяется.
    repeat = client.post("/operations", json=body | {"type": "delete", "params": {"other": 1}})

    assert repeat.status_code == 200
    assert repeat.json() == first.json()


@pytest.mark.parametrize("_", ATTEMPTS)
def test_concurrent_creations_with_one_id_create_one_operation(client: TestClient, _):
    body = new_operation()

    responses = race(*[lambda: client.post("/operations", json=body)] * 2)

    assert sorted(response.status_code for response in responses) == [200, 201]
    assert responses[0].json() == responses[1].json()


def test_creation_with_the_id_of_another_clients_operation_is_refused(client: TestClient):
    body = new_operation()
    client.post("/operations", json=body)

    response = client.post("/operations", json=body | {"client_id": str(uuid.uuid4())})

    assert response.status_code == 409
    assert response.json() == {"code": "refused", "reason": "id_taken", "operation": None}


def test_unknown_operation_is_not_found(client: TestClient):
    response = client.get(f"/operations/{uuid.uuid4()}")

    assert response.status_code == 404
    assert response.json() == {"code": "not_found"}


def test_transition_changes_state_version_and_moment(client: TestClient, operation: dict):
    response = transition(client, operation["id"], "created", 1, "uploading")

    assert response.status_code == 200
    moved = response.json()
    assert moved["state"] == "uploading"
    assert moved["version"] == 2
    assert moved["state_changed_at"] > operation["state_changed_at"]


@pytest.mark.parametrize("_", ATTEMPTS)
def test_of_two_concurrent_transitions_exactly_one_passes(client: TestClient, operation: dict, _):
    responses = race(
        lambda: transition(client, operation["id"], "created", 1, "uploading"),
        lambda: transition(client, operation["id"], "created", 1, "rolling_back"),
    )

    passed, refused = sorted(responses, key=lambda response: response.status_code)
    assert (passed.status_code, refused.status_code) == (200, 409)
    # Проигравший узнает фактические состояние и версию, а не то, что запрашивал сам.
    assert refused.json() == {
        "code": "refused",
        "reason": "state_mismatch",
        "operation": passed.json(),
    }
    assert client.get(f"/operations/{operation['id']}").json() == passed.json()


@pytest.mark.parametrize("version", [0, 2])
def test_transition_with_another_version_is_refused(
    client: TestClient, operation: dict, version: int
):
    response = transition(client, operation["id"], "created", version, "uploading")

    assert response.status_code == 409
    assert response.json() == {
        "code": "refused",
        "reason": "version_mismatch",
        "operation": operation,
    }


@pytest.mark.parametrize(
    ("type", "path"),
    [
        ("upload", ["uploading", "processing", "processed", "completed"]),
        ("replace", ["uploading", "rolling_back", "steps_rolled_back", "rolled_back"]),
        ("metadata_change", ["processing", "processing_failed", "rolling_back", "rolled_back"]),
        ("delete", ["rolling_back", "needs_intervention"]),
        ("download", ["completed"]),
        ("download", ["failed"]),
        ("metadata_query", ["failed"]),
        ("source_listing", ["needs_intervention"]),
    ],
)
def test_operation_walks_the_paths_of_its_type(client: TestClient, type: str, path: list[str]):
    body = new_operation(type=type)
    issue(client, body)
    operation = client.post("/operations", json=body).json()

    assert walk(client, operation, *path)["state"] == path[-1]


@pytest.mark.parametrize(
    ("type", "path", "new_state"),
    [
        # Загрузка не минует передачу файла, изменение метаинформации в нее не входит.
        ("upload", [], "processing"),
        ("metadata_change", [], "uploading"),
        ("metadata_query", [], "rolling_back"),
        ("upload", [], "failed"),
        # Назад и из конечного состояния переходов нет.
        ("upload", ["uploading"], "created"),
        ("download", ["completed"], "needs_intervention"),
        ("delete", ["processing"], "rolling_back"),
    ],
)
def test_transition_outside_the_state_machine_is_refused(
    client: TestClient, type: str, path: list[str], new_state: str
):
    body = new_operation(type=type)
    issue(client, body)
    operation = walk(client, client.post("/operations", json=body).json(), *path)

    response = transition(
        client, operation["id"], operation["state"], operation["version"], new_state
    )

    assert response.status_code == 409
    assert response.json() == {
        "code": "refused",
        "reason": "transition_not_allowed",
        "operation": operation,
    }


def test_transition_of_an_unknown_operation_is_not_found(client: TestClient):
    response = transition(client, str(uuid.uuid4()), "created", 1, "uploading")

    assert response.status_code == 404


def test_malformed_request_is_neither_a_refusal_nor_unavailability(client: TestClient):
    response = client.post("/operations", json=new_operation(type="no such type"))

    assert response.status_code == 422


@pytest.mark.parametrize("final_state", ["completed", "rolled_back"])
def test_transition_cannot_bypass_completion_and_rollback(
    client: TestClient, operation: dict, final_state: str
):
    """Иначе операция в конечном состоянии навсегда держала бы свои имена и файлы."""
    response = transition(client, operation["id"], "created", 1, final_state)

    assert response.status_code == 422
    assert client.get(f"/operations/{operation['id']}").json() == operation
