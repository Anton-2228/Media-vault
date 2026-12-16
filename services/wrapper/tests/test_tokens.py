import uuid
from datetime import datetime

import pytest
from conftest import issue, new_operation, walk
from fastapi.testclient import TestClient
from race import ATTEMPTS, race

UPLOAD_DEADLINE = "2031-01-01T00:00:00Z"


def new_token() -> str:
    # База общая на все тесты, поэтому токены не повторяются.
    return uuid.uuid4().hex


def replace_tokens(client: TestClient, operation: dict, *tokens: str):
    return client.put(f"/operations/{operation['id']}/tokens", json={"tokens": list(tokens)})


def start_upload(client: TestClient, token: str):
    return client.post("/tokens/start-upload", json={"token": token, "deadline": UPLOAD_DEADLINE})


def assert_refused(response, reason: str) -> None:
    assert response.status_code == 409
    assert response.json()["reason"] == reason


def test_token_moves_the_operation_to_uploading_with_a_new_deadline(
    client: TestClient, operation: dict
):
    token = new_token()
    assert replace_tokens(client, operation, token).status_code == 204

    response = start_upload(client, token)

    assert response.status_code == 200
    started = response.json()
    assert (started["id"], started["state"], started["version"]) == (
        operation["id"],
        "uploading",
        2,
    )
    assert datetime.fromisoformat(started["deadline"]) == datetime.fromisoformat(UPLOAD_DEADLINE)
    assert client.get(f"/operations/{operation['id']}").json() == started


def test_token_passes_only_once(client: TestClient, operation: dict):
    token = new_token()
    replace_tokens(client, operation, token)

    assert start_upload(client, token).status_code == 200
    second = start_upload(client, token)

    assert_refused(second, "token_not_found")
    assert second.json()["operation"] is None


def test_unknown_token_is_refused(client: TestClient):
    response = start_upload(client, new_token())

    assert response.json() == {"code": "refused", "reason": "token_not_found", "operation": None}


@pytest.mark.parametrize("_", ATTEMPTS)
def test_of_two_simultaneous_checks_of_one_token_exactly_one_passes(
    client: TestClient, operation: dict, _
):
    token = new_token()
    replace_tokens(client, operation, token)

    responses = race(*[lambda: start_upload(client, token)] * 2)

    assert sorted(response.status_code for response in responses) == [200, 409]
    assert client.get(f"/operations/{operation['id']}").json()["version"] == 2


def test_replacement_annuls_the_previous_tokens(client: TestClient, operation: dict):
    old, new = new_token(), new_token()
    replace_tokens(client, operation, old)

    assert replace_tokens(client, operation, new).status_code == 204

    assert_refused(start_upload(client, old), "token_not_found")
    assert start_upload(client, new).status_code == 200


def test_replacement_for_an_operation_not_in_created_is_refused(
    client: TestClient, operation: dict
):
    token = new_token()
    replace_tokens(client, operation, token)
    start_upload(client, token)

    response = replace_tokens(client, operation, new_token())

    assert_refused(response, "state_mismatch")
    assert response.json()["operation"]["state"] == "uploading"


def test_token_of_an_operation_not_in_created_is_refused_and_not_spent(
    client: TestClient, operation: dict
):
    token = new_token()
    replace_tokens(client, operation, token)
    rolling_back = walk(client, operation, "rolling_back")

    assert_refused(start_upload(client, token), "state_mismatch")
    # Отказ ничего не изменил: токен на месте, его аннулирует откат.
    assert_refused(start_upload(client, token), "state_mismatch")
    walk(client, rolling_back, "rolled_back")
    assert_refused(start_upload(client, token), "token_not_found")


def test_token_past_the_deadline_of_created_is_refused(client: TestClient):
    """ttl токена — крайний срок `created`: после него токен не действует, даже пока операцию
    не откатили."""
    body = new_operation(type="upload", deadline="2020-01-01T00:00:00Z")
    issue(client, body)
    operation = client.post("/operations", json=body).json()
    token = new_token()
    replace_tokens(client, operation, token)

    response = start_upload(client, token)

    assert_refused(response, "token_expired")
    assert response.json()["operation"] == operation
    assert client.get(f"/operations/{operation['id']}").json() == operation
