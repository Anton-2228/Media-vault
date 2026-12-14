"""Выборки периодических задач.

База общая на все тесты, поэтому проверяется только, какие из операций теста попали в выборку.
"""

import pytest
from conftest import new_operation, walk
from fastapi.testclient import TestClient

PAST = "2020-01-01T00:00:00Z"
FUTURE = "2030-01-01T00:00:00Z"


def create(client: TestClient, **overrides) -> dict:
    """Операция чтения: ей не нужен выданный id."""
    return client.post("/operations", json=new_operation(**overrides)).json()


def schedule(client: TestClient, operation: dict, **fields) -> dict:
    response = client.post(
        f"/operations/{operation['id']}/service-fields",
        json={"expected_state": operation["state"], "fields": fields},
    )
    assert response.status_code == 200
    return response.json()


def selected(client: TestClient, **selection) -> set[str]:
    response = client.post("/operations/select", json={"limit": 1000} | selection)
    assert response.status_code == 200
    return {operation["id"] for operation in response.json()["operations"]}


def test_deadline_passed_selects_only_expired_operations_in_the_given_states(client: TestClient):
    expired = create(client, deadline=PAST)
    alive = create(client, deadline=FUTURE)
    # Срок прошел, но относится к прежнему состоянию: операция уже не в выбранном.
    failed = walk(client, create(client, deadline=PAST), "failed")

    found = selected(client, states=["created"], deadline_passed=True)

    assert expired["id"] in found
    assert alive["id"] not in found
    assert failed["id"] not in found
    assert failed["id"] in selected(client, states=["failed"], deadline_passed=True)


def test_in_state_for_counts_from_the_last_transition(client: TestClient):
    operation = create(client)

    assert operation["id"] in selected(client, states=["created"], in_state_for=0)
    assert operation["id"] not in selected(client, states=["created"], in_state_for=3600)


def test_attempt_is_due_by_its_time_or_after_the_transition_when_unscheduled(client: TestClient):
    overdue = schedule(client, create(client), next_attempt_at=PAST)
    scheduled = schedule(client, create(client), next_attempt_at=FUTURE)
    unscheduled = create(client)

    soon = selected(client, states=["created"], attempt_due_after=0)
    later = selected(client, states=["created"], attempt_due_after=3600)

    assert overdue["id"] in soon and overdue["id"] in later
    assert scheduled["id"] not in soon and scheduled["id"] not in later
    assert unscheduled["id"] in soon and unscheduled["id"] not in later


def test_trash_and_type_filters(client: TestClient):
    cleaned = schedule(client, walk(client, create(client), "completed"), trash_cleaned=True)
    uncleaned = walk(client, create(client), "completed")
    download = walk(client, create(client, type="download"), "completed")

    found = selected(client, states=["completed"], types=["metadata_query"], trash_cleaned=False)

    assert uncleaned["id"] in found
    assert cleaned["id"] not in found
    assert download["id"] not in found


def test_batch_is_limited_and_reports_the_total(client: TestClient):
    for _ in range(3):
        create(client, type="source_listing")

    response = client.post(
        "/operations/select", json={"states": ["created"], "types": ["source_listing"], "limit": 2}
    ).json()

    assert len(response["operations"]) == 2
    assert response["total"] >= 3


@pytest.mark.parametrize(
    "selection", [{"states": []}, {"states": ["created"], "limit": 0}, {"limit": 10}]
)
def test_malformed_selection_is_rejected(client: TestClient, selection: dict):
    assert client.post("/operations/select", json=selection).status_code == 422
