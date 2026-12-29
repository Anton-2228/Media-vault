import json
import logging
import uuid
from datetime import UTC, datetime, timedelta
from urllib.parse import unquote

import pytest
from conftest import POSTGRES_IMAGE, TEST_TOKEN_KEY, unique_name
from fastapi.testclient import TestClient
from race import ATTEMPTS, race
from sqlalchemy import NullPool, create_engine, text
from testcontainers.community.postgres import PostgresContainer

from auth import init_admin
from auth.admins import AdminsService
from auth.database.mappers import AdminMapper
from auth.database.models import AdminModel
from auth.database.postgres import PostgresAuthDatabase
from auth.logs import JsonFormatter
from auth.main import create_app
from auth.metrics import (
    TOKEN_ISSUE_FAILURES,
    TOKEN_VERIFY_FAILURES,
    TOKENS_ISSUED,
)
from auth.security import ScryptSecretHasher
from auth.tokens import HmacTokenSigner, InvalidTokenError, TokenExpiredError


def _register_client(client: TestClient, name: str) -> tuple[str, str]:
    created = client.post("/applications", json={"name": name, "description": "Тестовый клиент"})
    assert created.status_code == 201
    app_id = created.json()["application_id"]
    assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200
    issued = client.get(f"/applications/{app_id}")
    assert issued.status_code == 200
    body = issued.json()
    return body["client_id"], body["secret"]


def _format_logs(caplog: pytest.LogCaptureFixture) -> list[str]:
    formatter = JsonFormatter()
    return [formatter.format(record) for record in caplog.records]


def test_initial_admin_creation_is_idempotent_and_hides_password(
    client: TestClient, database_url: str, caplog: pytest.LogCaptureFixture
):
    username = unique_name("admin")
    password = "SuperSecretAdminPassword!42"
    db = PostgresAuthDatabase(database_url)
    try:
        admins = AdminsService(db, ScryptSecretHasher())
        with caplog.at_level(logging.DEBUG):
            first_admin, first_created = admins.ensure_initial_admin(
                username=username, password=password
            )
            # Повторное создание с другим паролем ничего не ломает и не перезаписывает пароль.
            second_admin, second_created = admins.ensure_initial_admin(
                username=username, password="AnotherPassword!99"
            )
    finally:
        db.close()

    assert first_created is True
    assert second_created is False
    assert first_admin.id == second_admin.id
    assert first_admin.username == username
    assert all(password not in line for line in _format_logs(caplog))

    # Пароль в БД хранится только в виде хеша.
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.connect() as connection:
            stored_hash = connection.execute(
                text("SELECT password_hash FROM admins WHERE id = :id"),
                {"id": str(first_admin.id)},
            ).scalar_one()
    finally:
        engine.dispose()
    assert password not in stored_hash
    assert ScryptSecretHasher().verify(password, stored_hash)

    # Успешный вход и отказ на неверный пароль и неизвестное имя.
    with caplog.at_level(logging.DEBUG):
        ok = client.post("/admin/login", json={"username": username, "password": password})
        wrong_pw = client.post(
            "/admin/login", json={"username": username, "password": "WrongPassword"}
        )
        unknown = client.post(
            "/admin/login", json={"username": unique_name("nobody"), "password": password}
        )
        invalid = client.post("/admin/login", json={"username": username, "password": ""})

    assert ok.status_code == 200
    assert ok.json() == {"admin_id": str(first_admin.id), "username": username}
    assert wrong_pw.status_code == 401
    assert wrong_pw.json() == {"code": "invalid_credentials"}
    assert unknown.status_code == 401
    assert unknown.json() == {"code": "invalid_credentials"}
    assert invalid.status_code == 422

    # Пароль не попал ни в ответы, ни в логи.
    logs = _format_logs(caplog)
    assert all(password not in line and "WrongPassword" not in line for line in logs)


def test_init_admin_cli_entrypoint_is_idempotent(
    client: TestClient, database_url: str, monkeypatch: pytest.MonkeyPatch
):
    username = unique_name("cli-admin")
    password = "CliAdminPassword!123"
    monkeypatch.setenv("AUTH_DATABASE_URL", database_url)
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_USERNAME", username)
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_PASSWORD", password)

    init_admin.main()
    init_admin.main()

    login = client.post("/admin/login", json={"username": username, "password": password})
    assert login.status_code == 200
    assert login.json()["username"] == username

    # Без переменных команда завершается без ошибок.
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_USERNAME")
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_PASSWORD")
    init_admin.main()

    # Если задана только одна переменная — ошибка конфигурации.
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_USERNAME", username)
    with pytest.raises(ValueError):
        init_admin.main()


def test_concurrent_initial_admin_creation_creates_exactly_one(database_url: str):
    db = PostgresAuthDatabase(database_url)
    admins = AdminsService(db, ScryptSecretHasher())
    try:
        for _ in ATTEMPTS:
            username = unique_name("race-admin")

            def create(name: str = username):
                return admins.ensure_initial_admin(username=name, password="RacePassword!1")

            (first, created_1), (second, created_2) = race(create, create)
            assert first.id == second.id
            assert sorted([created_1, created_2]) == [False, True]
    finally:
        db.close()


def test_issue_and_verify_bearer_token_with_non_ascii_name(
    client: TestClient, caplog: pytest.LogCaptureFixture
):
    name = f"Телеграм сборщик №1 / тест % {uuid.uuid4().hex[:6]}"
    client_id, secret = _register_client(client, name)
    issued_before = TOKENS_ISSUED._value.get()

    with caplog.at_level(logging.DEBUG):
        token_resp = client.post("/tokens", json={"client_id": client_id, "secret": secret})

    assert token_resp.status_code == 200
    body = token_resp.json()
    assert body["token_type"] == "bearer"
    token = body["access_token"]
    expires_at = datetime.fromisoformat(body["expires_at"])
    assert expires_at > datetime.now(UTC)
    assert TOKENS_ISSUED._value.get() == issued_before + 1

    # Проверка работает и на точном пути, и на путях с суффиксом (формат Envoy ext_authz).
    for method, path in (
        ("GET", "/ext-authz/bearer"),
        ("POST", "/ext-authz/bearer/uploads"),
        ("DELETE", "/ext-authz/bearer/subscriptions/123"),
    ):
        with caplog.at_level(logging.DEBUG):
            verify = client.request(method, path, headers={"Authorization": f"Bearer {token}"})
        assert verify.status_code == 200
        assert verify.headers["X-Client-Id"] == client_id
        encoded_name = verify.headers["X-Client-Name"]
        assert encoded_name.isascii()
        assert unquote(encoded_name, errors="strict") == name
        assert datetime.fromisoformat(verify.headers["X-Client-Token-Expires-At"]) == expires_at

    # Ни секрет, ни bearer-token не попали в логи.
    logs = _format_logs(caplog)
    assert all(secret not in line and token not in line for line in logs)


def test_failed_token_attempts_log_warning_increment_metric_and_do_not_lock_client(
    client: TestClient, caplog: pytest.LogCaptureFixture
):
    client_id, secret = _register_client(client, unique_name("no-lockout"))
    bad_before = TOKEN_ISSUE_FAILURES.labels("invalid_credentials")._value.get()

    with caplog.at_level(logging.WARNING):
        for _ in range(10):
            resp = client.post("/tokens", json={"client_id": client_id, "secret": "wrong-secret"})
            assert resp.status_code == 401
            assert resp.json() == {"code": "invalid_credentials"}
        unknown_id = str(uuid.uuid4())
        unknown_resp = client.post("/tokens", json={"client_id": unknown_id, "secret": "any"})
        assert unknown_resp.status_code == 401

    assert TOKEN_ISSUE_FAILURES.labels("invalid_credentials")._value.get() == bad_before + 11
    warnings = [json.loads(line) for line in _format_logs(caplog)]
    assert any(
        entry["level"] == "WARNING" and entry.get("client_id") == client_id for entry in warnings
    )
    assert all("wrong-secret" not in json.dumps(entry) for entry in warnings)

    # После 10 неудачных попыток правильный секрет все равно выдает токен: блокировки нет.
    ok = client.post("/tokens", json={"client_id": client_id, "secret": secret})
    assert ok.status_code == 200


def test_blocked_revoked_and_version_bumped_clients_fail_immediately(
    client: TestClient, database_url: str
):
    client_id, secret = _register_client(client, unique_name("state-check"))
    token = client.post("/tokens", json={"client_id": client_id, "secret": secret}).json()[
        "access_token"
    ]
    assert (
        client.get("/ext-authz/bearer", headers={"Authorization": f"Bearer {token}"}).status_code
        == 200
    )

    engine = create_engine(database_url, poolclass=NullPool)
    try:
        # 1) Блокировка с увеличением версии токена: старый токен и выдача новых отклоняются сразу.
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE clients SET state = 'blocked', token_version = token_version + 1 "
                    "WHERE id = :id"
                ),
                {"id": client_id},
            )
        assert (
            client.get(
                "/ext-authz/bearer", headers={"Authorization": f"Bearer {token}"}
            ).status_code
            == 401
        )
        blocked_issue = client.post("/tokens", json={"client_id": client_id, "secret": secret})
        assert blocked_issue.status_code == 403
        assert blocked_issue.json() == {"code": "client_blocked"}
        # Неверный секрет у заблокированного отвечает invalid_credentials.
        assert (
            client.post("/tokens", json={"client_id": client_id, "secret": "wrong"}).status_code
            == 401
        )

        # 2) Разблокировка: старый токен все еще недействителен из-за token_version, новый работает.
        with engine.begin() as connection:
            connection.execute(
                text("UPDATE clients SET state = 'active' WHERE id = :id"), {"id": client_id}
            )
        assert (
            client.get(
                "/ext-authz/bearer", headers={"Authorization": f"Bearer {token}"}
            ).status_code
            == 401
        )
        new_token = client.post("/tokens", json={"client_id": client_id, "secret": secret}).json()[
            "access_token"
        ]
        assert (
            client.get(
                "/ext-authz/bearer", headers={"Authorization": f"Bearer {new_token}"}
            ).status_code
            == 200
        )

        # 3) Отзыв регистрации: токен отклоняется сразу, запрос нового отвечает client_revoked.
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE clients SET state = 'revoked', secret_hash = NULL, "
                    "token_version = token_version + 1 WHERE id = :id"
                ),
                {"id": client_id},
            )
        assert (
            client.get(
                "/ext-authz/bearer", headers={"Authorization": f"Bearer {new_token}"}
            ).status_code
            == 401
        )
        revoked_issue = client.post("/tokens", json={"client_id": client_id, "secret": secret})
        assert revoked_issue.status_code == 403
        assert revoked_issue.json() == {"code": "client_revoked"}
    finally:
        engine.dispose()


def test_invalid_and_expired_tokens_rejected_without_touching_database():
    postgres = PostgresContainer(POSTGRES_IMAGE, driver="psycopg").start()
    database = PostgresAuthDatabase(postgres.get_connection_url(), connect_timeout=2)
    signer = HmacTokenSigner(TEST_TOKEN_KEY, ttl_seconds=60)
    expired_token, _ = signer.issue(
        client_id=uuid.uuid4(),
        token_version=1,
        now=datetime.now(UTC) - timedelta(seconds=120),
    )
    valid_token, _ = signer.issue(client_id=uuid.uuid4(), token_version=1)
    postgres.stop()

    missing_before = TOKEN_VERIFY_FAILURES.labels("missing_token")._value.get()
    invalid_before = TOKEN_VERIFY_FAILURES.labels("invalid_token")._value.get()
    expired_before = TOKEN_VERIFY_FAILURES.labels("expired")._value.get()

    with TestClient(create_app(database, signer=signer)) as test_client:
        assert test_client.get("/ext-authz/bearer").status_code == 401
        assert (
            test_client.get(
                "/ext-authz/bearer", headers={"Authorization": "Basic dXNlcjpwYXNz"}
            ).status_code
            == 401
        )
        assert (
            test_client.get(
                "/ext-authz/bearer", headers={"Authorization": "Bearer forged.signature"}
            ).status_code
            == 401
        )
        assert (
            test_client.get(
                "/ext-authz/bearer", headers={"Authorization": f"Bearer {expired_token}"}
            ).status_code
            == 401
        )
        # А токен с верной подписью и неистекшим сроком доходит до БД и получает 503.
        db_down = test_client.get(
            "/ext-authz/bearer", headers={"Authorization": f"Bearer {valid_token}"}
        )
        assert db_down.status_code == 503
        assert db_down.json() == {"code": "database_unavailable"}

    assert TOKEN_VERIFY_FAILURES.labels("missing_token")._value.get() == missing_before + 1
    assert TOKEN_VERIFY_FAILURES.labels("invalid_token")._value.get() == invalid_before + 2
    assert TOKEN_VERIFY_FAILURES.labels("expired")._value.get() == expired_before + 1


def test_recovery_mode_rejects_tokens_but_keeps_admin_api_working(
    client: TestClient, database_url: str
):
    # Регистрируем клиента и администратора в обычном режиме и получаем действительный токен.
    client_id, secret = _register_client(client, unique_name("recovery"))
    valid_token = client.post("/tokens", json={"client_id": client_id, "secret": secret}).json()[
        "access_token"
    ]
    admin_user = unique_name("recovery-admin")
    admin_pass = "RecoveryAdminPass!1"
    db = PostgresAuthDatabase(database_url)
    try:
        AdminsService(db, ScryptSecretHasher()).ensure_initial_admin(
            username=admin_user, password=admin_pass
        )
    finally:
        db.close()

    # Запускаем экземпляр в режиме восстановления.
    recovery_app = create_app(
        PostgresAuthDatabase(database_url), token_key=TEST_TOKEN_KEY, recovery_mode=True
    )
    with TestClient(recovery_app) as recovery_client:
        verify_resp = recovery_client.get(
            "/ext-authz/bearer/uploads", headers={"Authorization": f"Bearer {valid_token}"}
        )
        assert verify_resp.status_code == 503
        assert verify_resp.json() == {"code": "recovery_mode"}

        issue_resp = recovery_client.post(
            "/tokens", json={"client_id": client_id, "secret": secret}
        )
        assert issue_resp.status_code == 503
        assert issue_resp.json() == {"code": "recovery_mode"}

        # Внутренний API администратора продолжает работать.
        assert (
            recovery_client.post(
                "/admin/login", json={"username": admin_user, "password": admin_pass}
            ).status_code
            == 200
        )
        assert recovery_client.get("/admin/applications").status_code == 200
        assert recovery_client.get("/admin/clients").status_code == 200


def test_metrics_expose_tokens_and_applications_by_state(client: TestClient):
    body = client.get("/metrics").text
    assert "auth_tokens_issued_total" in body
    assert "auth_token_issue_failures_total" in body
    assert "auth_token_verify_failures_total" in body
    for state in ("pending", "approved", "rejected", "issued"):
        assert f'auth_applications{{state="{state}"}}' in body


def test_hmac_token_signer_validation_and_edge_cases():
    with pytest.raises(ValueError):
        HmacTokenSigner(b"short-key")
    with pytest.raises(ValueError):
        HmacTokenSigner(TEST_TOKEN_KEY, ttl_seconds=0)

    signer = HmacTokenSigner(TEST_TOKEN_KEY, ttl_seconds=60)
    other_signer = HmacTokenSigner(b"another-signing-key-at-least-32-bytes-long", ttl_seconds=60)
    cid = uuid.uuid4()
    now = datetime(2026, 12, 28, 22, 0, 0, tzinfo=UTC)
    token, expires_at = signer.issue(client_id=cid, token_version=3, now=now)
    assert expires_at == now + timedelta(seconds=60)

    payload = signer.verify(token, now=now + timedelta(seconds=59))
    assert payload.client_id == cid
    assert payload.token_version == 3
    assert payload.expires_at == expires_at

    with pytest.raises(TokenExpiredError) as exc_info:
        signer.verify(token, now=expires_at)
    assert exc_info.value.client_id == cid

    for bad in ("not-a-token", "a.b.c", "кириллица.подпись", token[:-1] + "X"):
        with pytest.raises(InvalidTokenError):
            signer.verify(bad, now=now)
    with pytest.raises(InvalidTokenError):
        other_signer.verify(token, now=now)


def test_admin_mapper_converts_model_to_dto():
    now = datetime.now(UTC)
    admin_id = uuid.uuid4()
    model = AdminModel(
        id=admin_id,
        username="root-admin",
        password_hash="scrypt$16384$8$1$salt$digest",
        created_at=now,
        updated_at=now,
    )
    dto = AdminMapper.to_dto(model)
    assert dto.id == admin_id
    assert dto.username == "root-admin"
    assert dto.password_hash == "scrypt$16384$8$1$salt$digest"
    assert dto.created_at == now
    assert dto.updated_at == now
