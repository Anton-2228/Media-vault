import json
import logging

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel

from auth.api.errors import ServiceError
from auth.logs import JsonFormatter
from auth.main import create_app
from auth.settings import Settings


def test_metrics_count_requests_by_route_template_and_status():
    with TestClient(create_app(Settings())) as client:
        response = client.get("/metrics")
        assert response.status_code == 200

        # Первый запрос к /metrics уже учтен в гистограмме.
        metrics_body = client.get("/metrics").text
        assert (
            'http_request_duration_seconds_count{endpoint="/metrics",method="GET",status="200"}'
        ) in metrics_body


def test_unmatched_route_uses_unmatched_label():
    with TestClient(create_app(Settings())) as client:
        response = client.get("/no-such-route/12345")
        assert response.status_code == 404

        metrics_body = client.get("/metrics").text
        assert (
            'http_request_duration_seconds_count{endpoint="unmatched",method="GET",status="404"}'
        ) in metrics_body
        assert "12345" not in metrics_body


def test_service_error_returns_code_and_details():
    app: FastAPI = create_app(Settings())

    @app.get("/test-error")
    def fail() -> None:
        raise ServiceError("example_refused", 409, {"reason": "name_taken"})

    with TestClient(app) as client:
        response = client.get("/test-error")
        assert response.status_code == 409
        assert response.json() == {"code": "example_refused", "reason": "name_taken"}


def test_validation_error_does_not_leak_input_values(caplog: pytest.LogCaptureFixture):
    app: FastAPI = create_app(Settings())

    class Body(BaseModel):
        count: int

    @app.post("/test-validation")
    def endpoint(body: Body) -> dict:
        return {"count": body.count}

    secret_value = "super-secret-value-not-for-logs"
    with TestClient(app) as client, caplog.at_level(logging.DEBUG):
        response = client.post("/test-validation", json={"count": secret_value})

    assert response.status_code == 422
    assert secret_value not in response.text
    assert all(secret_value not in JsonFormatter().format(record) for record in caplog.records)


def test_log_record_is_json_with_client_id():
    record = logging.makeLogRecord(
        {"name": "auth", "levelname": "INFO", "msg": "token %s", "args": ("issued",)}
        | {"client_id": "9a2e"}
    )

    entry = json.loads(JsonFormatter().format(record))

    assert entry["message"] == "token issued"
    assert entry["level"] == "INFO"
    assert entry["client_id"] == "9a2e"


def test_settings_read_auth_env_prefix(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("AUTH_HOST", "0.0.0.0")
    monkeypatch.setenv("AUTH_PORT", "8080")
    monkeypatch.setenv("AUTH_LOG_LEVEL", "DEBUG")

    settings = Settings()

    assert settings.host == "0.0.0.0"
    assert settings.port == 8080
    assert settings.log_level == "DEBUG"
