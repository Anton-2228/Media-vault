import inspect
import json
import logging

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel

from notifier.api.errors import ServiceError
from notifier.logs import JsonFormatter
from notifier.main import create_app
from notifier.metrics import metrics
from notifier.settings import Settings


def test_metrics_count_requests_by_route_template_and_status():
    assert inspect.iscoroutinefunction(metrics)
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
    async def fail() -> None:
        raise ServiceError("example_refused", 409, {"reason": "conflict"})

    with TestClient(app) as client:
        response = client.get("/test-error")
        assert response.status_code == 409
        assert response.json() == {"code": "example_refused", "reason": "conflict"}


def test_validation_error_does_not_leak_input_values(caplog: pytest.LogCaptureFixture):
    app: FastAPI = create_app(Settings())

    class Body(BaseModel):
        count: int

    @app.post("/test-validation")
    async def endpoint(body: Body) -> dict:
        return {"count": body.count}

    secret_value = "super-secret-value-not-for-logs"
    with TestClient(app) as client, caplog.at_level(logging.DEBUG):
        response = client.post(
            "/test-validation",
            json={"count": secret_value},
            headers={"X-Client-Id": "client-123"},
        )

    assert response.status_code == 422
    assert secret_value not in response.text
    formatted = [JsonFormatter().format(record) for record in caplog.records]
    assert all(secret_value not in entry for entry in formatted)
    assert any(json.loads(entry).get("client_id") == "client-123" for entry in formatted)


def test_log_record_is_json_with_client_and_operation_id():
    record = logging.makeLogRecord(
        {
            "name": "notifier",
            "levelname": "INFO",
            "msg": "notification %s",
            "args": ("sent",),
        }
        | {"client_id": "9a2e", "operation_id": "op-42", "notification_id": "notif-7"}
    )

    entry = json.loads(JsonFormatter().format(record))

    assert entry["message"] == "notification sent"
    assert entry["level"] == "INFO"
    assert entry["client_id"] == "9a2e"
    assert entry["operation_id"] == "op-42"
    assert entry["notification_id"] == "notif-7"


def test_settings_read_notifier_env_prefix(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("NOTIFIER_HOST", "0.0.0.0")
    monkeypatch.setenv("NOTIFIER_PORT", "8080")
    monkeypatch.setenv("NOTIFIER_LOG_LEVEL", "DEBUG")

    settings = Settings()

    assert settings.host == "0.0.0.0"
    assert settings.port == 8080
    assert settings.log_level == "DEBUG"
