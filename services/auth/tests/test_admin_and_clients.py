import base64
import logging
import uuid
from datetime import UTC, datetime

import pytest
from conftest import unique_name
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from sqlalchemy import NullPool, create_engine, text

from auth.database.dto import ClientState
from auth.database.mappers import ClientMapper
from auth.database.models import ClientModel
from auth.logs import JsonFormatter
from auth.security import ScryptSecretHasher


def _submit(client: TestClient, name: str, description: str = "Описание сервиса") -> str:
    response = client.post("/applications", json={"name": name, "description": description})
    assert response.status_code == 201
    return response.json()["application_id"]


def test_admin_lists_applications_and_filters_by_state(client: TestClient):
    pending_name = unique_name("list-pending")
    approved_name = unique_name("list-approved")
    rejected_name = unique_name("list-rejected")

    pending_id = _submit(client, pending_name, "Ожидающая заявка")
    approved_id = _submit(client, approved_name, "Одобренная заявка")
    rejected_id = _submit(client, rejected_name, "Отклоненная заявка")

    assert client.post(f"/admin/applications/{approved_id}/approve").status_code == 200
    assert (
        client.post(
            f"/admin/applications/{rejected_id}/reject",
            json={"reason": "Дублирующий сервис"},
        ).status_code
        == 200
    )

    all_apps = client.get("/admin/applications")
    assert all_apps.status_code == 200
    by_id = {item["application_id"]: item for item in all_apps.json()["applications"]}
    assert by_id[pending_id]["name"] == pending_name
    assert by_id[pending_id]["description"] == "Ожидающая заявка"
    assert by_id[pending_id]["state"] == "pending"
    assert by_id[pending_id]["rejection_reason"] is None
    assert by_id[pending_id]["created_at"]
    assert by_id[approved_id]["state"] == "approved"
    assert by_id[rejected_id]["state"] == "rejected"
    assert by_id[rejected_id]["rejection_reason"] == "Дублирующий сервис"

    only_pending = client.get("/admin/applications", params={"state": "pending"})
    assert only_pending.status_code == 200
    pending_ids = {item["application_id"] for item in only_pending.json()["applications"]}
    assert pending_id in pending_ids
    assert approved_id not in pending_ids
    assert rejected_id not in pending_ids


def test_only_pending_application_can_be_approved_or_rejected(client: TestClient):
    unknown_id = uuid.uuid4()
    assert client.post(f"/admin/applications/{unknown_id}/approve").status_code == 404
    assert (
        client.post(f"/admin/applications/{unknown_id}/reject", json={"reason": "Нет"}).status_code
        == 404
    )

    approved_id = _submit(client, unique_name("already-approved"))
    assert client.post(f"/admin/applications/{approved_id}/approve").status_code == 200

    again_approve = client.post(f"/admin/applications/{approved_id}/approve")
    assert again_approve.status_code == 409
    assert again_approve.json() == {"code": "invalid_state", "state": "approved"}

    reject_after_approve = client.post(
        f"/admin/applications/{approved_id}/reject", json={"reason": "Поздно"}
    )
    assert reject_after_approve.status_code == 409
    assert reject_after_approve.json() == {"code": "invalid_state", "state": "approved"}

    # Выдаем учетные данные — для выданной заявки переходы тоже запрещены.
    assert client.get(f"/applications/{approved_id}").status_code == 200
    assert client.post(f"/admin/applications/{approved_id}/approve").json() == {
        "code": "invalid_state",
        "state": "issued",
    }

    rejected_id = _submit(client, unique_name("already-rejected"))
    assert (
        client.post(
            f"/admin/applications/{rejected_id}/reject", json={"reason": "Причина"}
        ).status_code
        == 200
    )
    approve_after_reject = client.post(f"/admin/applications/{rejected_id}/approve")
    assert approve_after_reject.status_code == 409
    assert approve_after_reject.json() == {"code": "invalid_state", "state": "rejected"}


@pytest.mark.parametrize("reason", ["", "   ", "bad\x00reason", "r" * 2001])
def test_reject_application_validates_reason(client: TestClient, reason: str):
    app_id = _submit(client, unique_name("bad-reason"))
    response = client.post(f"/admin/applications/{app_id}/reject", json={"reason": reason})
    assert response.status_code == 422


def test_concurrent_approve_and_reject_succeeds_for_exactly_one(client: TestClient):
    for _ in ATTEMPTS:
        app_id = _submit(client, unique_name("race-decide"))

        def approve(aid: str = app_id):
            return client.post(f"/admin/applications/{aid}/approve")

        def reject(aid: str = app_id):
            return client.post(f"/admin/applications/{aid}/reject", json={"reason": "Гонка"})

        approve_resp, reject_resp = race(approve, reject)
        assert sorted([approve_resp.status_code, reject_resp.status_code]) == [200, 409]
        if approve_resp.status_code == 200:
            assert reject_resp.json() == {"code": "invalid_state", "state": "approved"}
        else:
            assert approve_resp.json() == {"code": "invalid_state", "state": "rejected"}


def test_approved_application_issues_credentials_once_and_never_stores_or_logs_secret(
    client: TestClient, database_url: str, caplog: pytest.LogCaptureFixture
):
    name = unique_name("issue-once")
    app_id = _submit(client, name, "Сборщик фото")
    assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200

    # Пока заявка одобрена, но учетные данные еще не забраны, имя все равно занято.
    duplicate_while_approved = client.post(
        "/applications", json={"name": name, "description": "Попытка занять имя"}
    )
    assert duplicate_while_approved.status_code == 409
    assert duplicate_while_approved.json() == {"code": "name_taken"}

    with caplog.at_level(logging.DEBUG):
        first = client.get(f"/applications/{app_id}")

    assert first.status_code == 200
    body = first.json()
    assert body["application_id"] == app_id
    assert body["name"] == name
    assert body["state"] == "issued"
    client_id = uuid.UUID(body["client_id"])
    assert client_id.version == 4
    secret = body["secret"]
    # Минимум 256 бит энтропии (32 байта в urlsafe base64).
    raw_bytes = base64.urlsafe_b64decode(secret + "=" * (-len(secret) % 4))
    assert len(raw_bytes) >= 32

    # Секрет не попал ни в один лог.
    formatted_logs = [JsonFormatter().format(record) for record in caplog.records]
    assert all(secret not in line for line in formatted_logs)

    # Повторный запрос статуса не возвращает секрет.
    second = client.get(f"/applications/{app_id}")
    assert second.status_code == 200
    assert second.json() == {
        "application_id": app_id,
        "name": name,
        "state": "issued",
    }

    # В базе хранится только хеш секрета, а не сам секрет.
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.connect() as connection:
            secret_hash = connection.execute(
                text("SELECT secret_hash FROM clients WHERE id = :id"),
                {"id": str(client_id)},
            ).scalar_one()
    finally:
        engine.dispose()

    assert secret_hash is not None
    assert secret not in secret_hash
    assert ScryptSecretHasher().verify(secret, secret_hash)

    # Зарегистрированный сервис виден в списке администратора без хеша секрета.
    clients_resp = client.get("/admin/clients")
    assert clients_resp.status_code == 200
    listed = {item["client_id"]: item for item in clients_resp.json()["clients"]}
    assert str(client_id) in listed
    assert listed[str(client_id)]["name"] == name
    assert listed[str(client_id)]["description"] == "Сборщик фото"
    assert listed[str(client_id)]["state"] == "active"
    assert "secret_hash" not in listed[str(client_id)]

    # Фильтр по состоянию работает.
    blocked_clients = client.get("/admin/clients", params={"state": "blocked"})
    assert blocked_clients.status_code == 200
    assert str(client_id) not in {item["client_id"] for item in blocked_clients.json()["clients"]}


def test_concurrent_status_requests_on_approved_application_issue_secret_once(
    client: TestClient, database_url: str
):
    for _ in ATTEMPTS:
        name = unique_name("race-issue")
        app_id = _submit(client, name)
        assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200

        def fetch(aid: str = app_id):
            return client.get(f"/applications/{aid}")

        responses = race(fetch, fetch)
        assert [r.status_code for r in responses] == [200, 200]
        bodies = [r.json() for r in responses]
        with_secret = [b for b in bodies if "secret" in b]
        without_secret = [b for b in bodies if "secret" not in b]
        assert len(with_secret) == 1
        assert len(without_secret) == 1
        assert without_secret[0] == {
            "application_id": app_id,
            "name": name,
            "state": "issued",
        }

        engine = create_engine(database_url, poolclass=NullPool)
        try:
            with engine.connect() as connection:
                count = connection.execute(
                    text("SELECT count(*) FROM clients WHERE name = :name"),
                    {"name": name},
                ).scalar_one()
        finally:
            engine.dispose()
        assert count == 1


def test_application_with_active_client_name_is_rejected_and_revoked_name_is_free(
    client: TestClient, database_url: str
):
    name = unique_name("active-client")
    app_id = _submit(client, name)
    assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200
    issued = client.get(f"/applications/{app_id}")
    assert issued.status_code == 200
    client_id = issued.json()["client_id"]

    # Имя занято действующим сервисом-пользователем.
    rejected = client.post("/applications", json={"name": name, "description": "Повторное имя"})
    assert rejected.status_code == 409
    assert rejected.json() == {"code": "name_taken"}

    # После отзыва сервиса-пользователя (шаг 5.2) его имя освобождается.
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as connection:
            connection.execute(
                text("UPDATE clients SET state = 'revoked', secret_hash = NULL WHERE id = :id"),
                {"id": client_id},
            )
    finally:
        engine.dispose()

    reused = client.post(
        "/applications", json={"name": name, "description": "Новый сервис с тем же именем"}
    )
    assert reused.status_code == 201


def test_concurrent_issue_and_submit_with_same_name_never_allows_duplicate(
    client: TestClient,
):
    for _ in ATTEMPTS:
        name = unique_name("race-issue-submit")
        app_id = _submit(client, name)
        assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200

        def issue(aid: str = app_id):
            return client.get(f"/applications/{aid}")

        def submit(app_name: str = name):
            return client.post(
                "/applications", json={"name": app_name, "description": "Конкурентная заявка"}
            )

        issue_resp, submit_resp = race(issue, submit)
        assert issue_resp.status_code == 200
        assert "secret" in issue_resp.json()
        assert submit_resp.status_code == 409
        assert submit_resp.json() == {"code": "name_taken"}


def test_scrypt_hasher_generates_salted_hashes_and_verifies():
    hasher = ScryptSecretHasher()
    secret = hasher.generate_secret()
    other = hasher.generate_secret()
    assert secret != other

    first_hash = hasher.hash(secret)
    second_hash = hasher.hash(secret)
    assert first_hash != second_hash
    assert secret not in first_hash
    assert hasher.verify(secret, first_hash)
    assert hasher.verify(secret, second_hash)
    assert not hasher.verify(other, first_hash)
    assert not hasher.verify(secret, "malformed")
    assert not hasher.verify(secret, "scrypt$bad$8$1$aa$bb")


def test_client_mapper_converts_model_to_dto():
    now = datetime.now(UTC)
    client_id = uuid.uuid4()
    model = ClientModel(
        id=client_id,
        name="collector",
        description="Описание",
        state="active",
        secret_hash="scrypt$16384$8$1$salt$digest",
        token_version=1,
        created_at=now,
        updated_at=now,
    )

    dto = ClientMapper.to_dto(model)

    assert dto.id == client_id
    assert dto.name == "collector"
    assert dto.description == "Описание"
    assert dto.state == ClientState.ACTIVE
    assert dto.secret_hash == "scrypt$16384$8$1$salt$digest"
    assert dto.token_version == 1
    assert dto.created_at == now
    assert dto.updated_at == now
