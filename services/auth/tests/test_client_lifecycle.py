import base64
import json
import logging
import uuid
from datetime import UTC, datetime

import pytest
from conftest import TEST_TOKEN_KEY, unique_name
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from sqlalchemy import NullPool, create_engine, text
from sqlalchemy.exc import IntegrityError

from auth.database.dto import OutboxAction, OutboxState, OutboxTarget
from auth.database.mappers import OutboxOrderMapper
from auth.database.models import OutboxOrderModel
from auth.database.postgres import PostgresAuthDatabase
from auth.logs import JsonFormatter
from auth.main import create_app
from auth.security import ScryptSecretHasher


def _register_client(client: TestClient, name: str) -> tuple[str, str]:
    created = client.post("/applications", json={"name": name, "description": "Тестовый сервис"})
    assert created.status_code == 201
    app_id = created.json()["application_id"]
    assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200
    issued = client.get(f"/applications/{app_id}")
    assert issued.status_code == 200
    body = issued.json()
    return body["client_id"], body["secret"]


def _issue_token(client: TestClient, client_id: str, secret: str) -> str:
    response = client.post("/tokens", json={"client_id": client_id, "secret": secret})
    assert response.status_code == 200
    return response.json()["access_token"]


def _fetch_outbox(database_url: str, client_id: str) -> list[dict]:
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.connect() as connection:
            rows = connection.execute(
                text(
                    "SELECT id, target, action, client_id, client_name, state, attempts, "
                    "next_attempt_at, delivered_at FROM outbox_orders "
                    "WHERE client_id = :cid ORDER BY created_at, target"
                ),
                {"cid": client_id},
            ).mappings()
            return [dict(row) for row in rows]
    finally:
        engine.dispose()


def _fetch_client_row(database_url: str, client_id: str) -> dict:
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.connect() as connection:
            row = (
                connection.execute(
                    text(
                        "SELECT id, name, state, secret_hash, revocation_reason, token_version "
                        "FROM clients WHERE id = :cid"
                    ),
                    {"cid": client_id},
                )
                .mappings()
                .one()
            )
            return dict(row)
    finally:
        engine.dispose()


def _json_logs(caplog: pytest.LogCaptureFixture) -> list[dict]:
    formatter = JsonFormatter()
    return [json.loads(formatter.format(record)) for record in caplog.records]


def test_block_and_unblock_client_creates_outbox_invalidates_tokens_and_logs(
    client: TestClient, database_url: str, caplog: pytest.LogCaptureFixture
):
    name = unique_name("block-flow")
    client_id, secret = _register_client(client, name)
    old_token = _issue_token(client, client_id, secret)
    assert (
        client.get(
            "/ext-authz/bearer", headers={"Authorization": f"Bearer {old_token}"}
        ).status_code
        == 200
    )

    # Неизвестный клиент — 404.
    unknown = uuid.uuid4()
    assert client.post(f"/admin/clients/{unknown}/block").status_code == 404
    assert client.post(f"/admin/clients/{unknown}/unblock").status_code == 404

    # Разблокировать активного нельзя.
    assert client.post(f"/admin/clients/{client_id}/unblock").json() == {
        "code": "invalid_state",
        "state": "active",
    }

    with caplog.at_level(logging.INFO):
        blocked = client.post(f"/admin/clients/{client_id}/block")

    assert blocked.status_code == 200
    assert blocked.json()["state"] == "blocked"
    assert blocked.json()["revocation_reason"] is None

    # Повторная блокировка отклоняется и не создает второе поручение.
    again = client.post(f"/admin/clients/{client_id}/block")
    assert again.status_code == 409
    assert again.json() == {"code": "invalid_state", "state": "blocked"}

    # В таблице поручений ровно одно поручение нотифайеру о блокировке.
    orders = _fetch_outbox(database_url, client_id)
    assert len(orders) == 1
    assert orders[0]["id"].version == 4
    assert orders[0]["target"] == "notifier"
    assert orders[0]["action"] == "block"
    assert str(orders[0]["client_id"]) == client_id
    assert orders[0]["client_name"] == name
    assert orders[0]["state"] == "pending"
    assert orders[0]["attempts"] == 0
    assert orders[0]["next_attempt_at"] is not None
    assert orders[0]["delivered_at"] is None

    # Прежний токен перестает проходить сразу, новый не выдается, имя остается занято.
    assert (
        client.get(
            "/ext-authz/bearer", headers={"Authorization": f"Bearer {old_token}"}
        ).status_code
        == 401
    )
    issue_blocked = client.post("/tokens", json={"client_id": client_id, "secret": secret})
    assert issue_blocked.status_code == 403
    assert issue_blocked.json() == {"code": "client_blocked"}
    assert (
        client.post("/applications", json={"name": name, "description": "Повтор"}).status_code
        == 409
    )

    # Разблокировка: прежний токен по-прежнему недействителен, новый токен выдается и работает.
    with caplog.at_level(logging.INFO):
        unblocked = client.post(f"/admin/clients/{client_id}/unblock")
    assert unblocked.status_code == 200
    assert unblocked.json()["state"] == "active"
    assert len(_fetch_outbox(database_url, client_id)) == 1

    assert (
        client.get(
            "/ext-authz/bearer", headers={"Authorization": f"Bearer {old_token}"}
        ).status_code
        == 401
    )
    new_token = _issue_token(client, client_id, secret)
    assert (
        client.get(
            "/ext-authz/bearer", headers={"Authorization": f"Bearer {new_token}"}
        ).status_code
        == 200
    )

    logs = _json_logs(caplog)
    assert any(
        e["level"] == "INFO"
        and e.get("client_id") == client_id
        and e.get("actor") == "admin"
        and e.get("action") == "block"
        for e in logs
    )
    assert any(
        e["level"] == "INFO"
        and e.get("client_id") == client_id
        and e.get("actor") == "admin"
        and e.get("action") == "unblock"
        for e in logs
    )


def test_admin_revoke_frees_name_deletes_secret_creates_two_orders_and_returns_reason(
    client: TestClient, database_url: str, caplog: pytest.LogCaptureFixture
):
    name = unique_name("admin-revoke")
    client_id, secret = _register_client(client, name)
    token = _issue_token(client, client_id, secret)

    with caplog.at_level(logging.INFO):
        revoked = client.post(
            f"/admin/clients/{client_id}/revoke",
            json={"reason": "Компрометация сервиса"},
        )

    assert revoked.status_code == 200
    assert revoked.json()["state"] == "revoked"
    assert revoked.json()["revocation_reason"] == "Компрометация сервиса"

    # В БД хеш секрета удален, идентификатор остался навсегда.
    row = _fetch_client_row(database_url, client_id)
    assert row["state"] == "revoked"
    assert row["secret_hash"] is None
    assert row["revocation_reason"] == "Компрометация сервиса"

    # В таблице поручений ровно два поручения: subscriptions и notifier.
    orders = _fetch_outbox(database_url, client_id)
    assert len(orders) == 2
    assert {(o["target"], o["action"], o["state"], o["client_name"]) for o in orders} == {
        ("subscriptions", "revoke", "pending", name),
        ("notifier", "revoke", "pending", name),
    }

    # Токен перестает проходить сразу; запрос токена отвечает «регистрация отозвана» с причиной.
    assert (
        client.get("/ext-authz/bearer", headers={"Authorization": f"Bearer {token}"}).status_code
        == 401
    )
    token_resp = client.post("/tokens", json={"client_id": client_id, "secret": secret})
    assert token_resp.status_code == 403
    assert token_resp.json() == {"code": "client_revoked", "reason": "Компрометация сервиса"}

    # Повторные действия над отозванным отклоняются с 409 и не создают лишних поручений.
    for path, body in (
        (f"/admin/clients/{client_id}/block", None),
        (f"/admin/clients/{client_id}/unblock", None),
        (f"/admin/clients/{client_id}/reissue-secret", None),
        (f"/admin/clients/{client_id}/revoke", {"reason": "Еще раз"}),
    ):
        resp = client.post(path, json=body)
        assert resp.status_code == 409
        assert resp.json() == {"code": "invalid_state", "state": "revoked"}
    assert len(_fetch_outbox(database_url, client_id)) == 2

    # Название освободилось: новая заявка проходит и получает новый client_id.
    new_client_id, _ = _register_client(client, name)
    assert new_client_id != client_id

    logs = _json_logs(caplog)
    assert any(
        e["level"] == "INFO"
        and e.get("client_id") == client_id
        and e.get("actor") == "admin"
        and e.get("action") == "revoke"
        and e.get("reason") == "Компрометация сервиса"
        for e in logs
    )


def test_admin_can_revoke_blocked_client_and_validates_reason(
    client: TestClient, database_url: str
):
    client_id, _ = _register_client(client, unique_name("revoke-blocked"))
    assert client.post(f"/admin/clients/{client_id}/block").status_code == 200

    for bad_reason in ("", "   ", "bad\x00reason", "r" * 2001):
        assert (
            client.post(
                f"/admin/clients/{client_id}/revoke", json={"reason": bad_reason}
            ).status_code
            == 422
        )

    assert (
        client.post(
            f"/admin/clients/{client_id}/revoke", json={"reason": "Выведен из работы"}
        ).status_code
        == 200
    )
    orders = _fetch_outbox(database_url, client_id)
    assert {(o["target"], o["action"]) for o in orders} == {
        ("notifier", "block"),
        ("subscriptions", "revoke"),
        ("notifier", "revoke"),
    }


def test_self_revoke_by_bearer_token(
    client: TestClient, database_url: str, caplog: pytest.LogCaptureFixture
):
    name = unique_name("self-revoke")
    client_id, secret = _register_client(client, name)
    token = _issue_token(client, client_id, secret)

    # Без токена или с поддельным токеном — 401.
    assert client.post("/clients/me/revoke").status_code == 401
    assert (
        client.post(
            "/clients/me/revoke", headers={"Authorization": "Bearer forged.sig"}
        ).status_code
        == 401
    )

    with caplog.at_level(logging.INFO):
        resp = client.post("/clients/me/revoke", headers={"Authorization": f"Bearer {token}"})

    assert resp.status_code == 200
    assert resp.json() == {"client_id": client_id, "name": name, "state": "revoked"}

    # Повторный запрос с тем же токеном и проверка ext_authz отклоняются сразу.
    assert (
        client.post("/clients/me/revoke", headers={"Authorization": f"Bearer {token}"}).status_code
        == 401
    )
    assert (
        client.get("/ext-authz/bearer", headers={"Authorization": f"Bearer {token}"}).status_code
        == 401
    )
    token_resp = client.post("/tokens", json={"client_id": client_id, "secret": secret})
    assert token_resp.status_code == 403
    assert token_resp.json() == {"code": "client_revoked"}

    # Секрет удален, два поручения записаны, имя свободно.
    row = _fetch_client_row(database_url, client_id)
    assert row["secret_hash"] is None
    assert row["revocation_reason"] is None
    orders = _fetch_outbox(database_url, client_id)
    assert {(o["target"], o["action"], o["state"]) for o in orders} == {
        ("subscriptions", "revoke", "pending"),
        ("notifier", "revoke", "pending"),
    }
    new_client_id, _ = _register_client(client, name)
    assert new_client_id != client_id

    # Запись INFO с actor="client", самого токена в логах нет.
    logs = _json_logs(caplog)
    assert all(token not in json.dumps(entry) for entry in logs)
    assert any(
        e["level"] == "INFO"
        and e.get("client_id") == client_id
        and e.get("actor") == "client"
        and e.get("action") == "revoke"
        for e in logs
    )


def test_reissue_secret_invalidates_old_secret_and_tokens_without_logging_secret(
    client: TestClient, database_url: str, caplog: pytest.LogCaptureFixture
):
    name = unique_name("reissue")
    client_id, old_secret = _register_client(client, name)
    old_token = _issue_token(client, client_id, old_secret)

    assert client.post(f"/admin/clients/{uuid.uuid4()}/reissue-secret").status_code == 404

    with caplog.at_level(logging.DEBUG):
        resp = client.post(f"/admin/clients/{client_id}/reissue-secret")

    assert resp.status_code == 200
    body = resp.json()
    assert body["client_id"] == client_id
    assert body["name"] == name
    assert body["state"] == "active"
    new_secret = body["secret"]
    assert new_secret != old_secret
    raw_bytes = base64.urlsafe_b64decode(new_secret + "=" * (-len(new_secret) % 4))
    assert len(raw_bytes) >= 32

    # Поручения при перевыпуске секрета не создаются.
    assert _fetch_outbox(database_url, client_id) == []

    # В базе только хеш нового секрета, в логах и в /admin/clients секрета нет.
    row = _fetch_client_row(database_url, client_id)
    assert new_secret not in row["secret_hash"]
    assert ScryptSecretHasher().verify(new_secret, row["secret_hash"])
    assert not ScryptSecretHasher().verify(old_secret, row["secret_hash"])

    logs = _json_logs(caplog)
    assert all(new_secret not in json.dumps(entry) for entry in logs)
    assert any(
        e["level"] == "INFO"
        and e.get("client_id") == client_id
        and e.get("actor") == "admin"
        and e.get("action") == "reissue_secret"
        for e in logs
    )

    # Старые токены и старый секрет не действуют, новый секрет выдает рабочий токен.
    assert (
        client.get(
            "/ext-authz/bearer", headers={"Authorization": f"Bearer {old_token}"}
        ).status_code
        == 401
    )
    assert (
        client.post("/tokens", json={"client_id": client_id, "secret": old_secret}).status_code
        == 401
    )
    new_token = _issue_token(client, client_id, new_secret)
    assert (
        client.get(
            "/ext-authz/bearer", headers={"Authorization": f"Bearer {new_token}"}
        ).status_code
        == 200
    )

    # Перевыпуск секрета работает и для заблокированного клиента.
    assert client.post(f"/admin/clients/{client_id}/block").status_code == 200
    blocked_reissue = client.post(f"/admin/clients/{client_id}/reissue-secret")
    assert blocked_reissue.status_code == 200
    third_secret = blocked_reissue.json()["secret"]
    assert (
        client.post("/tokens", json={"client_id": client_id, "secret": new_secret}).status_code
        == 401
    )
    assert (
        client.post("/tokens", json={"client_id": client_id, "secret": third_secret}).status_code
        == 403
    )
    assert client.post(f"/admin/clients/{client_id}/unblock").status_code == 200
    assert (
        client.post("/tokens", json={"client_id": client_id, "secret": third_secret}).status_code
        == 200
    )


def test_state_change_and_outbox_are_atomic_on_mid_transaction_failure(
    client: TestClient, database_url: str
):
    # 1) Сбой при вставке второго поручения в revoke_client (дубликат PK) откатывает все.
    c1_id, _ = _register_client(client, unique_name("atomic-revoke"))
    before_c1 = _fetch_client_row(database_url, c1_id)

    db = PostgresAuthDatabase(database_url)
    try:
        dup_id = uuid.uuid4()
        with pytest.raises(IntegrityError):
            db.revoke_client(
                uuid.UUID(c1_id),
                reason="Не должно примениться",
                subscriptions_order_id=dup_id,
                notifier_order_id=dup_id,
            )

        after_c1 = _fetch_client_row(database_url, c1_id)
        assert after_c1["state"] == "active"
        assert after_c1["secret_hash"] == before_c1["secret_hash"]
        assert after_c1["revocation_reason"] is None
        assert after_c1["token_version"] == before_c1["token_version"]
        assert _fetch_outbox(database_url, c1_id) == []

        # 2) Сбой при вставке поручения в block_client (коллизия order_id с существующим)
        # откатывает изменение состояния и версии токена.
        c2_id, _ = _register_client(client, unique_name("atomic-block-donor"))
        _, existing_order = db.block_client(uuid.UUID(c2_id), order_id=uuid.uuid4())

        c3_id, _ = _register_client(client, unique_name("atomic-block-target"))
        before_c3 = _fetch_client_row(database_url, c3_id)
        with pytest.raises(IntegrityError):
            db.block_client(uuid.UUID(c3_id), order_id=existing_order.id)

        after_c3 = _fetch_client_row(database_url, c3_id)
        assert after_c3["state"] == "active"
        assert after_c3["token_version"] == before_c3["token_version"]
        assert _fetch_outbox(database_url, c3_id) == []
    finally:
        db.close()


def test_concurrent_block_and_revoke_produce_exact_outbox_orders(
    client: TestClient, database_url: str
):
    for _ in ATTEMPTS:
        # Одновременная блокировка: проходит ровно одна, поручение ровно одно.
        cid_block, _ = _register_client(client, unique_name("race-block"))

        def do_block(cid: str = cid_block):
            return client.post(f"/admin/clients/{cid}/block")

        r1, r2 = race(do_block, do_block)
        assert sorted([r1.status_code, r2.status_code]) == [200, 409]
        assert len(_fetch_outbox(database_url, cid_block)) == 1

        # Одновременный отзыв администратором и самим клиентом: проходит ровно один, поручений два.
        cid_rev, secret_rev = _register_client(client, unique_name("race-revoke"))
        tok_rev = _issue_token(client, cid_rev, secret_rev)

        def admin_revoke(cid: str = cid_rev):
            return client.post(f"/admin/clients/{cid}/revoke", json={"reason": "Гонка"})

        def self_revoke(tok: str = tok_rev):
            return client.post("/clients/me/revoke", headers={"Authorization": f"Bearer {tok}"})

        admin_r, self_r = race(admin_revoke, self_revoke)
        assert (admin_r.status_code == 200) ^ (self_r.status_code == 200)
        if admin_r.status_code == 200:
            assert self_r.status_code == 401
        else:
            assert admin_r.status_code == 409
        orders = _fetch_outbox(database_url, cid_rev)
        assert len(orders) == 2
        assert {o["target"] for o in orders} == {"subscriptions", "notifier"}


def test_recovery_mode_rejects_self_revoke_but_allows_admin_actions(
    client: TestClient, database_url: str
):
    client_id, secret = _register_client(client, unique_name("recovery-lifecycle"))
    token = _issue_token(client, client_id, secret)

    recovery_app = create_app(
        PostgresAuthDatabase(database_url), token_key=TEST_TOKEN_KEY, recovery_mode=True
    )
    with TestClient(recovery_app) as recovery_client:
        self_rev = recovery_client.post(
            "/clients/me/revoke", headers={"Authorization": f"Bearer {token}"}
        )
        assert self_rev.status_code == 503
        assert self_rev.json() == {"code": "recovery_mode"}

        # Внутренний API администратора работает в режиме восстановления.
        assert recovery_client.post(f"/admin/clients/{client_id}/block").status_code == 200
        assert recovery_client.post(f"/admin/clients/{client_id}/unblock").status_code == 200
        assert recovery_client.post(f"/admin/clients/{client_id}/reissue-secret").status_code == 200
        assert (
            recovery_client.post(
                f"/admin/clients/{client_id}/revoke", json={"reason": "Повтор после отката БД"}
            ).status_code
            == 200
        )


def test_outbox_order_mapper_converts_model_to_dto():
    now = datetime.now(UTC)
    order_id = uuid.uuid4()
    client_id = uuid.uuid4()
    model = OutboxOrderModel(
        id=order_id,
        target="notifier",
        action="block",
        client_id=client_id,
        client_name="collector",
        state="pending",
        attempts=0,
        next_attempt_at=now,
        delivered_at=None,
        created_at=now,
        updated_at=now,
    )
    dto = OutboxOrderMapper.to_dto(model)
    assert dto.id == order_id
    assert dto.target == OutboxTarget.NOTIFIER
    assert dto.action == OutboxAction.BLOCK
    assert dto.client_id == client_id
    assert dto.client_name == "collector"
    assert dto.state == OutboxState.PENDING
    assert dto.attempts == 0
    assert dto.next_attempt_at == now
    assert dto.delivered_at is None
