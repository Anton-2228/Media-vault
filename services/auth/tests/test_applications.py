import uuid
from datetime import UTC, datetime

import pytest
from conftest import unique_name
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from sqlalchemy import NullPool, create_engine, text

from auth.database.dto import ApplicationState
from auth.database.mappers import ApplicationMapper
from auth.database.models import ApplicationModel


def test_submit_application_and_get_pending_status(client: TestClient):
    name = unique_name("telegram")
    created = client.post(
        "/applications",
        json={"name": f"  {name}  ", "description": "  Сборщик медиа из Telegram  "},
    )
    assert created.status_code == 201
    body = created.json()
    application_id = uuid.UUID(body["application_id"])
    assert application_id.version == 4
    assert body["name"] == name
    assert body["state"] == "pending"
    assert body["created_at"]

    status_response = client.get(f"/applications/{application_id}")
    assert status_response.status_code == 200
    assert status_response.json() == {
        "application_id": str(application_id),
        "name": name,
        "state": "pending",
    }


def test_get_status_of_unknown_application_returns_404(client: TestClient):
    response = client.get(f"/applications/{uuid.uuid4()}")
    assert response.status_code == 404
    assert response.json() == {"code": "not_found"}


def test_get_status_of_rejected_application_returns_reason(
    client: TestClient, database_url: str
):
    name = unique_name("rejected")
    created = client.post(
        "/applications",
        json={"name": name, "description": "Описание сервиса"},
    )
    assert created.status_code == 201
    application_id = created.json()["application_id"]

    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE applications SET state = 'rejected', rejection_reason = :reason "
                    "WHERE id = :id"
                ),
                {"id": application_id, "reason": "Не указаны источники файлов"},
            )
    finally:
        engine.dispose()

    response = client.get(f"/applications/{application_id}")
    assert response.status_code == 200
    assert response.json() == {
        "application_id": application_id,
        "name": name,
        "state": "rejected",
        "rejection_reason": "Не указаны источники файлов",
    }

    # После отклонения название свободно для новой заявки.
    resubmitted = client.post(
        "/applications",
        json={"name": name, "description": "Повторная заявка с источниками"},
    )
    assert resubmitted.status_code == 201
    assert resubmitted.json()["application_id"] != application_id


def test_duplicate_pending_name_is_rejected_immediately(client: TestClient):
    name = unique_name("dup")
    first = client.post("/applications", json={"name": name, "description": "Первая заявка"})
    assert first.status_code == 201

    second = client.post("/applications", json={"name": name, "description": "Вторая заявка"})
    assert second.status_code == 409
    assert second.json() == {"code": "name_taken"}


def test_concurrent_submissions_with_same_name_accept_exactly_one(client: TestClient):
    for _ in ATTEMPTS:
        name = unique_name("race")

        def submit(app_name: str = name):
            return client.post(
                "/applications",
                json={"name": app_name, "description": "Одновременная подача"},
            )

        responses = race(submit, submit)
        statuses = sorted(response.status_code for response in responses)
        assert statuses == [201, 409]
        rejected = next(response for response in responses if response.status_code == 409)
        assert rejected.json() == {"code": "name_taken"}


@pytest.mark.parametrize(
    "payload",
    [
        {"name": "", "description": "valid"},
        {"name": "   ", "description": "valid"},
        {"name": "bad\nname", "description": "valid"},
        {"name": "bad\x00name", "description": "valid"},
        {"name": "a" * 129, "description": "valid"},
        {"name": "valid-name", "description": ""},
        {"name": "valid-name", "description": "   "},
        {"name": "valid-name", "description": "bad\x00desc"},
        {"name": "valid-name", "description": "d" * 2001},
    ],
)
def test_invalid_application_fields_return_422(client: TestClient, payload: dict[str, str]):
    response = client.post("/applications", json=payload)
    assert response.status_code == 422


def test_application_mapper_converts_model_to_dto():
    now = datetime.now(UTC)
    app_id = uuid.uuid4()
    model = ApplicationModel(
        id=app_id,
        name="collector",
        description="Описание",
        state="rejected",
        rejection_reason="Нет описания источников",
        created_at=now,
        updated_at=now,
    )

    dto = ApplicationMapper.to_dto(model)

    assert dto.id == app_id
    assert dto.name == "collector"
    assert dto.description == "Описание"
    assert dto.state == ApplicationState.REJECTED
    assert dto.rejection_reason == "Нет описания источников"
    assert dto.created_at == now
    assert dto.updated_at == now
