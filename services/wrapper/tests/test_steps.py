import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from sqlalchemy import NullPool, create_engine, text


def add_step(client: TestClient, operation_id: str, number: int, state: str = "created", **body):
    return client.post(
        f"/operations/{operation_id}/steps",
        json={"id": str(uuid.uuid4()), "number": number, "expected_state": state} | body,
    )


def steps(client: TestClient, operation_id: str) -> list[dict]:
    return client.get(f"/operations/{operation_id}/steps").json()


def test_steps_are_recorded_in_order(client: TestClient, operation: dict):
    first = add_step(client, operation["id"], 1, data={"action": "move"})
    second = add_step(client, operation["id"], 2, data={"action": "write json"})

    assert (first.status_code, second.status_code) == (201, 201)
    assert steps(client, operation["id"]) == [first.json(), second.json()]
    assert first.json()["data"] == {"action": "move"}


@pytest.mark.parametrize("_", ATTEMPTS)
def test_of_two_concurrent_steps_with_one_number_one_is_recorded(
    client: TestClient, operation: dict, _
):
    responses = race(*[lambda: add_step(client, operation["id"], 1)] * 2)

    recorded, refused = sorted(responses, key=lambda response: response.status_code)
    assert (recorded.status_code, refused.status_code) == (201, 409)
    assert refused.json()["reason"] == "number_not_next"
    assert steps(client, operation["id"]) == [recorded.json()]


@pytest.mark.parametrize("number", [2, 3])
def test_step_out_of_order_is_refused(client: TestClient, operation: dict, number: int):
    response = add_step(client, operation["id"], number)

    assert response.status_code == 409
    assert response.json() == {
        "code": "refused",
        "reason": "number_not_next",
        "operation": operation,
    }
    assert steps(client, operation["id"]) == []


def test_step_with_a_number_already_recorded_is_refused(client: TestClient, operation: dict):
    recorded = add_step(client, operation["id"], 1)

    response = add_step(client, operation["id"], 1)

    assert response.status_code == 409
    assert response.json()["reason"] == "number_not_next"
    assert steps(client, operation["id"]) == [recorded.json()]


def test_step_for_an_operation_in_another_state_is_refused(client: TestClient, operation: dict):
    response = add_step(client, operation["id"], 1, state="processing")

    assert response.status_code == 409
    assert response.json() == {
        "code": "refused",
        "reason": "state_mismatch",
        "operation": operation,
    }
    assert steps(client, operation["id"]) == []


def test_repeated_step_returns_the_recorded_one(client: TestClient, operation: dict):
    body = {"id": str(uuid.uuid4()), "data": {"action": "move"}}
    first = add_step(client, operation["id"], 1, **body)

    repeat = add_step(client, operation["id"], 1, **body | {"data": {"action": "other"}})

    assert repeat.status_code == 200
    assert repeat.json() == first.json()
    assert steps(client, operation["id"]) == [first.json()]


def test_step_id_recorded_under_another_number_is_refused(client: TestClient, operation: dict):
    step_id = str(uuid.uuid4())
    add_step(client, operation["id"], 1, id=step_id)

    response = add_step(client, operation["id"], 2, id=step_id)

    assert response.status_code == 409
    assert response.json()["reason"] == "step_id_taken"
    assert len(steps(client, operation["id"])) == 1


def test_step_waits_for_a_transition_in_flight_and_is_refused(
    client: TestClient, operation: dict, database_url: str
):
    """Шаг не записывается для состояния, из которого операция уже уходит."""
    with create_engine(database_url, poolclass=NullPool).connect() as transition_in_flight:
        transition_in_flight.execute(
            text("UPDATE operations SET state = 'uploading', version = 2 WHERE id = :id"),
            {"id": operation["id"]},
        )
        with ThreadPoolExecutor(1) as pool:
            step = pool.submit(add_step, client, operation["id"], 1)
            time.sleep(0.3)
            # Без блокировки строки шаг к этому моменту уже был бы записан для уходящего состояния.
            assert not step.done()
            transition_in_flight.commit()

    assert (step.result().status_code, step.result().json()["reason"]) == (409, "state_mismatch")
    assert steps(client, operation["id"]) == []


def test_steps_of_an_unknown_operation_are_not_found(client: TestClient):
    unknown = str(uuid.uuid4())

    assert add_step(client, unknown, 1).status_code == 404
    assert client.get(f"/operations/{unknown}/steps").status_code == 404


def test_a_step_cannot_be_changed_or_deleted(client: TestClient, operation: dict):
    step = add_step(client, operation["id"], 1).json()
    collection = f"/operations/{operation['id']}/steps"

    for method in ("PUT", "PATCH", "DELETE"):
        assert client.request(method, collection).status_code == 405
        assert client.request(method, f"{collection}/{step['id']}").status_code == 404
    assert steps(client, operation["id"]) == [step]
