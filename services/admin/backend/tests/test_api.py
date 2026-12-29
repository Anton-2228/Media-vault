import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from admin.auth_client import (
    AdminIdentity,
    Application,
    ApplicationState,
    AuthClient,
    AuthInvalidCredentialsError,
    AuthNotFoundError,
    AuthStateConflictError,
    AuthUnavailableError,
    AuthValidationError,
    Client,
    ClientState,
    ReissuedSecret,
)
from admin.logs import JsonFormatter
from admin.main import create_app
from admin.rate_limit import InMemoryLoginRateLimiter
from admin.sessions import HmacSessionManager
from admin.settings import Settings

TEST_SESSION_KEY = SecretStr("test-admin-session-signing-key-32b!")
ADMIN_PASSWORD = "ultra-secret-admin-password-123"
REISSUED_SECRET = "ultra-secret-reissued-client-token-987"


class FakeAuthClient(AuthClient):
    """Заглушка внутреннего API сервиса `auth` по контракту `admin`."""

    def __init__(self) -> None:
        self.admin = AdminIdentity(admin_id=uuid4(), username="admin")
        self.password = ADMIN_PASSWORD
        self.login_calls = 0
        self.unavailable = False
        self.error_override: Exception | None = None
        now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
        self.app_id = uuid4()
        self.client_id = uuid4()
        self.application = Application(
            application_id=self.app_id,
            name="telegram-collector",
            description="Собирает фото из Telegram",
            state="pending",
            rejection_reason=None,
            created_at=now,
            updated_at=now,
        )
        self.client = Client(
            client_id=self.client_id,
            name="phone-sync",
            description="Синхронизация с телефона",
            state="active",
            revocation_reason=None,
            created_at=now,
            updated_at=now,
        )
        self.closed = False

    def _maybe_raise(self) -> None:
        if self.unavailable:
            raise AuthUnavailableError("auth is down")
        if self.error_override is not None:
            raise self.error_override

    def login(self, *, username: str, password: str) -> AdminIdentity:
        self.login_calls += 1
        self._maybe_raise()
        if username == self.admin.username and password == self.password:
            return self.admin
        raise AuthInvalidCredentialsError()

    def list_applications(self, *, state: ApplicationState | None = None) -> list[Application]:
        self._maybe_raise()
        if state is not None and self.application.state != state.value:
            return []
        return [self.application]

    def approve_application(self, application_id: UUID) -> Application:
        self._maybe_raise()
        if application_id != self.app_id:
            raise AuthNotFoundError()
        self.application = self.application.model_copy(update={"state": "approved"})
        return self.application

    def reject_application(self, application_id: UUID, *, reason: str) -> Application:
        self._maybe_raise()
        if application_id != self.app_id:
            raise AuthNotFoundError()
        self.application = self.application.model_copy(
            update={"state": "rejected", "rejection_reason": reason}
        )
        return self.application

    def list_clients(self, *, state: ClientState | None = None) -> list[Client]:
        self._maybe_raise()
        if state is not None and self.client.state != state.value:
            return []
        return [self.client]

    def block_client(self, client_id: UUID) -> Client:
        self._maybe_raise()
        if client_id != self.client_id:
            raise AuthNotFoundError()
        self.client = self.client.model_copy(update={"state": "blocked"})
        return self.client

    def unblock_client(self, client_id: UUID) -> Client:
        self._maybe_raise()
        if client_id != self.client_id:
            raise AuthNotFoundError()
        self.client = self.client.model_copy(update={"state": "active"})
        return self.client

    def revoke_client(self, client_id: UUID, *, reason: str) -> Client:
        self._maybe_raise()
        if client_id != self.client_id:
            raise AuthNotFoundError()
        self.client = self.client.model_copy(
            update={"state": "revoked", "revocation_reason": reason}
        )
        return self.client

    def reissue_client_secret(self, client_id: UUID) -> ReissuedSecret:
        self._maybe_raise()
        if client_id != self.client_id:
            raise AuthNotFoundError()
        return ReissuedSecret(
            client_id=self.client.client_id,
            name=self.client.name,
            state=self.client.state,
            secret=REISSUED_SECRET,
        )

    def close(self) -> None:
        self.closed = True


def _build_env(
    *,
    settings_overrides: dict | None = None,
    session_clock=None,
    rate_clock=None,
):
    settings = Settings(session_key=TEST_SESSION_KEY, **(settings_overrides or {}))
    fake_auth = FakeAuthClient()
    sessions = HmacSessionManager(
        settings.session_key.get_secret_value().encode("utf-8"),
        ttl_seconds=settings.session_ttl,
        clock=session_clock,
    )
    limiter = InMemoryLoginRateLimiter(
        max_failures=settings.login_max_failures,
        window_seconds=settings.login_window_seconds,
        block_seconds=settings.login_block_seconds,
        clock=rate_clock or (lambda: 1000.0),
    )
    app = create_app(
        settings, auth_client=fake_auth, session_manager=sessions, rate_limiter=limiter
    )
    return app, fake_auth


def test_requests_without_session_are_rejected():
    app, fake_auth = _build_env()
    endpoints = [
        ("GET", "/api/auth/me", None),
        ("GET", "/api/applications", None),
        ("POST", f"/api/applications/{fake_auth.app_id}/approve", None),
        ("POST", f"/api/applications/{fake_auth.app_id}/reject", {"reason": "нет"}),
        ("GET", "/api/clients", None),
        ("POST", f"/api/clients/{fake_auth.client_id}/block", None),
        ("POST", f"/api/clients/{fake_auth.client_id}/unblock", None),
        ("POST", f"/api/clients/{fake_auth.client_id}/revoke", {"reason": "нет"}),
        ("POST", f"/api/clients/{fake_auth.client_id}/reissue-secret", None),
    ]
    with TestClient(app) as client:
        for method, path, body in endpoints:
            resp = client.request(method, path, json=body)
            assert resp.status_code == 401, (method, path)
            assert resp.json() == {"code": "unauthorized"}


def test_login_opens_session_and_logout_revokes_cookie():
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    app, fake_auth = _build_env(session_clock=lambda: now)

    with TestClient(app) as client:
        resp = client.post(
            "/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD}
        )
        assert resp.status_code == 200
        assert resp.headers["cache-control"] == "no-store"
        set_cookie = resp.headers["set-cookie"]
        assert "httponly" in set_cookie.lower()
        assert "samesite=lax" in set_cookie.lower()
        assert "; secure" not in set_cookie.lower()
        assert resp.json()["admin_id"] == str(fake_auth.admin.admin_id)
        saved_cookie = client.cookies["admin_session"]

        me = client.get("/api/auth/me")
        assert me.status_code == 200
        assert me.json()["username"] == "admin"

        out = client.post("/api/auth/logout")
        assert out.status_code == 204
        assert client.get("/api/auth/me").status_code == 401

        # Даже повторно подставленная старая cookie после logout не принимается.
        client.cookies.set("admin_session", saved_cookie)
        assert client.get("/api/auth/me").status_code == 401

    assert fake_auth.closed is True


def test_expired_session_cookie_is_rejected():
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    app, _ = _build_env(settings_overrides={"session_ttl": 60}, session_clock=lambda: now)
    with TestClient(app) as client:
        assert (
            client.post(
                "/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD}
            ).status_code
            == 200
        )
        now = now + timedelta(seconds=61)
        assert client.get("/api/auth/me").status_code == 401


def test_sixth_failed_login_blocks_address_for_15_minutes():
    now = 5000.0
    app, fake_auth = _build_env(rate_clock=lambda: now)

    with TestClient(app) as client:
        for _ in range(5):
            now += 1.0
            resp = client.post(
                "/api/auth/login", json={"username": "admin", "password": "wrong-password"}
            )
            assert resp.status_code == 401
            assert resp.json() == {"code": "invalid_credentials"}

        # Шестая неудачная попытка за минуту блокирует адрес на 15 минут.
        now += 1.0
        blocked = client.post(
            "/api/auth/login", json={"username": "admin", "password": "wrong-password"}
        )
        assert blocked.status_code == 429
        assert blocked.json() == {"code": "too_many_login_attempts", "retry_after": 900}
        assert blocked.headers["retry-after"] == "900"
        calls_when_blocked = fake_auth.login_calls

        # Даже с верным паролем в период блокировки запрос отклоняется без обращения к auth.
        now += 10.0
        still_blocked = client.post(
            "/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD}
        )
        assert still_blocked.status_code == 429
        assert still_blocked.headers["retry-after"] == "890"
        assert fake_auth.login_calls == calls_when_blocked

        # Подмена X-Forwarded-For не обходит блокировку при trust_proxy_headers=False.
        spoofed = client.post(
            "/api/auth/login",
            json={"username": "admin", "password": ADMIN_PASSWORD},
            headers={"X-Forwarded-For": "203.0.113.55"},
        )
        assert spoofed.status_code == 429

        # Через 15 минут блокировка снимается и вход проходит.
        now += 890.0
        ok = client.post("/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD})
        assert ok.status_code == 200


def test_rate_limiter_separates_addresses_when_proxy_headers_trusted():
    now = 100.0
    app, _ = _build_env(settings_overrides={"trust_proxy_headers": True}, rate_clock=lambda: now)
    with TestClient(app) as client:
        for _ in range(6):
            client.post(
                "/api/auth/login",
                json={"username": "admin", "password": "wrong"},
                headers={"X-Forwarded-For": "198.51.100.10, 10.0.0.1"},
            )
        assert (
            client.post(
                "/api/auth/login",
                json={"username": "admin", "password": ADMIN_PASSWORD},
                headers={"X-Forwarded-For": "198.51.100.10"},
            ).status_code
            == 429
        )
        assert (
            client.post(
                "/api/auth/login",
                json={"username": "admin", "password": ADMIN_PASSWORD},
                headers={"X-Forwarded-For": "198.51.100.20"},
            ).status_code
            == 200
        )


def test_auth_unavailable_does_not_count_as_failed_login():
    app, fake_auth = _build_env()
    fake_auth.unavailable = True

    with TestClient(app) as client:
        for _ in range(7):
            resp = client.post(
                "/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD}
            )
            assert resp.status_code == 503
            assert resp.json() == {"code": "auth_unavailable"}

        fake_auth.unavailable = False
        ok = client.post("/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD})
        assert ok.status_code == 200


def test_proxy_endpoints_and_no_secret_or_password_in_logs(caplog: pytest.LogCaptureFixture):
    app, fake_auth = _build_env()

    with TestClient(app) as client, caplog.at_level(logging.DEBUG):
        # Неудачный и успешный вход.
        assert (
            client.post(
                "/api/auth/login", json={"username": "admin", "password": "wrong-" + ADMIN_PASSWORD}
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD}
            ).status_code
            == 200
        )

        # Заявки: список, одобрение, отклонение.
        apps = client.get("/api/applications", params={"state": "pending"})
        assert apps.status_code == 200
        assert len(apps.json()["applications"]) == 1

        approved = client.post(f"/api/applications/{fake_auth.app_id}/approve")
        assert approved.status_code == 200
        assert approved.json()["state"] == "approved"

        rejected = client.post(
            f"/api/applications/{fake_auth.app_id}/reject", json={"reason": "неизвестный источник"}
        )
        assert rejected.status_code == 200
        assert rejected.json()["rejection_reason"] == "неизвестный источник"

        # Сервисы-пользователи: список, блокировка, разблокировка, перевыпуск секрета, отзыв.
        clients = client.get("/api/clients", params={"state": "active"})
        assert clients.status_code == 200
        assert len(clients.json()["clients"]) == 1

        assert client.post(f"/api/clients/{fake_auth.client_id}/block").json()["state"] == "blocked"
        assert (
            client.post(f"/api/clients/{fake_auth.client_id}/unblock").json()["state"] == "active"
        )

        reissued = client.post(f"/api/clients/{fake_auth.client_id}/reissue-secret")
        assert reissued.status_code == 200
        assert reissued.headers["cache-control"] == "no-store"
        assert reissued.json()["secret"] == REISSUED_SECRET

        revoked = client.post(
            f"/api/clients/{fake_auth.client_id}/revoke", json={"reason": "больше не используется"}
        )
        assert revoked.status_code == 200
        assert revoked.json()["state"] == "revoked"

        metrics_text = client.get("/metrics").text
        assert 'admin_login_attempts_total{result="success"}' in metrics_text
        assert 'admin_login_attempts_total{result="invalid_credentials"}' in metrics_text

    formatted_logs = [JsonFormatter().format(record) for record in caplog.records]
    assert formatted_logs
    for line in formatted_logs:
        assert ADMIN_PASSWORD not in line
        assert REISSUED_SECRET not in line
    # Логи действий над сервисом-пользователем содержат client_id.
    assert any(str(fake_auth.client_id) in line for line in formatted_logs)


def test_proxy_error_propagation():
    app, fake_auth = _build_env()
    with TestClient(app) as client:
        assert (
            client.post(
                "/api/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD}
            ).status_code
            == 200
        )

        fake_auth.error_override = AuthNotFoundError()
        resp = client.post(f"/api/clients/{fake_auth.client_id}/block")
        assert resp.status_code == 404
        assert resp.json() == {"code": "not_found"}

        fake_auth.error_override = AuthStateConflictError("revoked")
        resp = client.post(f"/api/clients/{fake_auth.client_id}/block")
        assert resp.status_code == 409
        assert resp.json() == {"code": "invalid_state", "state": "revoked"}

        fake_auth.error_override = AuthValidationError(
            [{"type": "value_error", "loc": ["body", "reason"], "msg": "bad"}]
        )
        resp = client.post(
            f"/api/clients/{fake_auth.client_id}/revoke", json={"reason": "валидная причина"}
        )
        assert resp.status_code == 422
        assert resp.json()["detail"][0]["msg"] == "bad"

        fake_auth.error_override = AuthUnavailableError("down")
        resp = client.get("/api/clients")
        assert resp.status_code == 503
        assert resp.json() == {"code": "auth_unavailable"}
