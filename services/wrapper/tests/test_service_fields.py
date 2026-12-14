import uuid

import pytest
from conftest import new_operation, walk
from fastapi.testclient import TestClient


def set_fields(client: TestClient, operation: dict, fields: dict, state: str | None = None):
    return client.post(
        f"/operations/{operation['id']}/service-fields",
        json={"expected_state": state or operation["state"], "fields": fields},
    )


def test_only_the_given_fields_change(client: TestClient, operation: dict):
    first = set_fields(client, operation, {"attempts": 2, "next_attempt_at": "2030-01-01T00:00Z"})
    second = set_fields(client, operation, {"trash_cleaned": True})

    assert first.status_code == second.status_code == 200
    changed = second.json()
    assert changed["attempts"] == 2
    assert changed["resends"] == 0
    assert changed["next_attempt_at"] == "2030-01-01T00:00:00Z"
    assert changed["trash_cleaned"] is True
    assert client.get(f"/operations/{operation['id']}").json() == changed


def test_change_keeps_state_and_version_so_a_transition_read_before_it_passes(
    client: TestClient, operation: dict
):
    changed = set_fields(client, operation, {"resends": 1}).json()

    assert (changed["state"], changed["version"]) == (operation["state"], operation["version"])
    assert changed["state_changed_at"] == operation["state_changed_at"]
    assert walk(client, operation, "uploading")["state"] == "uploading"


def test_next_attempt_time_can_be_cleared(client: TestClient, operation: dict):
    set_fields(client, operation, {"next_attempt_at": "2030-01-01T00:00:00Z"})

    response = set_fields(client, operation, {"next_attempt_at": None})

    assert response.json()["next_attempt_at"] is None


def test_change_in_another_state_is_refused_and_changes_nothing(
    client: TestClient, operation: dict
):
    response = set_fields(client, operation, {"attempts": 1}, state="rolling_back")

    assert response.status_code == 409
    assert response.json() == {
        "code": "refused",
        "reason": "state_mismatch",
        "operation": operation,
    }


@pytest.mark.parametrize(
    "fields",
    [{}, {"attempts": -1}, {"attempts": None}, {"next_attempt_at": "2030-01-01T00:00:00"}],
)
def test_malformed_change_is_rejected(client: TestClient, operation: dict, fields: dict):
    assert set_fields(client, operation, fields).status_code == 422


def test_change_of_an_unknown_operation_is_not_found(client: TestClient):
    operation = {"id": str(uuid.uuid4()), "state": "created"}

    assert set_fields(client, operation, {"attempts": 1}).status_code == 404


def test_transition_resets_the_schedule_and_keeps_the_rest(client: TestClient):
    """Повторные отправки и время следующей попытки относятся к состоянию, как крайний срок."""
    operation = client.post("/operations", json=new_operation(type="download")).json()
    fields = {
        "attempts": 3,
        "resends": 2,
        "next_attempt_at": "2030-01-01T00:00:00Z",
        "trash_cleaned": True,
    }
    set_fields(client, operation, fields)

    completed = walk(client, operation, "completed")

    assert completed["resends"] == 0
    assert completed["next_attempt_at"] is None
    assert (completed["attempts"], completed["trash_cleaned"]) == (3, True)
