import json
import logging

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel, SecretStr

from admin.api.errors import ServiceError
from admin.logs import JsonFormatter
from admin.main import create_app
from admin.settings import Settings

TEST_SESSION_KEY = SecretStr("test-admin-session-signing-key-32b!")


def make_settings(**overrides) -> Settings:
    return Settings(session_key=TEST_SESSION_KEY, **overrides)


def test_metrics_count_requests_by_route_template_and_status():
    with TestClient(create_app(make_settings())) as client:
        response = client.get("/metrics")
        assert response.status_code == 200

        # Первый запрос к /metrics уже учтен в гистограмме.
        metrics_body = client.get("/metrics").text
        assert (
            'http_request_duration_seconds_count{endpoint="/metrics",method="GET",status="200"}'
        ) in metrics_body


def test_unmatched_route_uses_unmatched_label():
    with TestClient(create_app(make_settings())) as client:
        response = client.get("/no-such-route/12345")
        assert response.status_code == 404

        metrics_body = client.get("/metrics").text
        assert (
            'http_request_duration_seconds_count{endpoint="unmatched",method="GET",status="404"}'
        ) in metrics_body
        assert "12345" not in metrics_body


def test_service_error_returns_code_and_details():
    app: FastAPI = create_app(make_settings())

    @app.get("/test-error")
    def fail() -> None:
        raise ServiceError("example_refused", 409, {"reason": "invalid_state"})

    with TestClient(app) as client:
        response = client.get("/test-error")
        assert response.status_code == 409
        assert response.json() == {"code": "example_refused", "reason": "invalid_state"}


def test_validation_error_does_not_leak_input_values(caplog: pytest.LogCaptureFixture):
    app: FastAPI = create_app(make_settings())

    class Body(BaseModel):
        count: int

    @app.post("/test-validation")
    def endpoint(body: Body) -> dict:
        return {"count": body.count}

    secret_value = "super-secret-password-not-for-logs"
    with TestClient(app) as client, caplog.at_level(logging.DEBUG):
        response = client.post("/test-validation", json={"count": secret_value})

    assert response.status_code == 422
    assert secret_value not in response.text
    assert all(secret_value not in JsonFormatter().format(record) for record in caplog.records)


def test_log_record_is_json_with_client_id():
    record = logging.makeLogRecord(
        {"name": "admin", "levelname": "INFO", "msg": "client %s", "args": ("blocked",)}
        | {"client_id": "9a2e"}
    )

    entry = json.loads(JsonFormatter().format(record))

    assert entry["message"] == "client blocked"
    assert entry["level"] == "INFO"
    assert entry["client_id"] == "9a2e"


def test_settings_read_admin_env_prefix(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("ADMIN_HOST", "0.0.0.0")
    monkeypatch.setenv("ADMIN_PORT", "8080")
    monkeypatch.setenv("ADMIN_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("ADMIN_AUTH_URL", "http://auth-custom:9000")
    monkeypatch.setenv("ADMIN_SESSION_KEY", "x" * 32)
    monkeypatch.setenv("ADMIN_SESSION_TTL", "1800")
    monkeypatch.setenv("ADMIN_SESSION_COOKIE_SECURE", "true")
    monkeypatch.setenv("ADMIN_LOGIN_MAX_FAILURES", "3")
    monkeypatch.setenv("ADMIN_LOGIN_WINDOW_SECONDS", "30")
    monkeypatch.setenv("ADMIN_LOGIN_BLOCK_SECONDS", "300")

    settings = Settings()

    assert settings.host == "0.0.0.0"
    assert settings.port == 8080
    assert settings.log_level == "DEBUG"
    assert settings.auth_url == "http://auth-custom:9000"
    assert settings.session_key.get_secret_value() == "x" * 32
    assert settings.session_ttl == 1800
    assert settings.session_cookie_secure is True
    assert settings.login_max_failures == 3
    assert settings.login_window_seconds == 30.0
    assert settings.login_block_seconds == 300.0
