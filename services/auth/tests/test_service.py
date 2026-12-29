import json
import logging

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from conftest import POSTGRES_IMAGE, TEST_TOKEN_KEY, migrate, unique_name
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlalchemy import NullPool, create_engine
from testcontainers.community.postgres import PostgresContainer

from auth.api.errors import ServiceError
from auth.database.models import Base
from auth.database.postgres import PostgresAuthDatabase
from auth.logs import JsonFormatter
from auth.main import create_app
from auth.settings import Settings


def test_migrations_produce_the_schema_the_models_describe(database_url: str):
    with create_engine(database_url, poolclass=NullPool).connect() as connection:
        difference = compare_metadata(MigrationContext.configure(connection), Base.metadata)

    assert difference == []


def test_stopped_database_gives_database_unavailable():
    postgres = PostgresContainer(POSTGRES_IMAGE, driver="psycopg").start()
    database = PostgresAuthDatabase(postgres.get_connection_url(), connect_timeout=2)
    with TestClient(create_app(database, token_key=TEST_TOKEN_KEY)) as test_client:
        try:
            migrate(postgres.get_connection_url())
            # В пуле теперь есть соединение, которое умрет вместе с базой.
            created = test_client.post(
                "/applications",
                json={"name": unique_name("stop"), "description": "Проверка недоступности БД"},
            )
            assert created.status_code == 201
            application_id = created.json()["application_id"]
        finally:
            postgres.stop()

        for response in (
            test_client.get(f"/applications/{application_id}"),
            test_client.post(
                "/applications",
                json={"name": unique_name("after-stop"), "description": "После остановки БД"},
            ),
        ):
            assert response.status_code == 503
            assert response.json() == {"code": "database_unavailable"}

        # /metrics продолжает отвечать 200 даже при недоступной БД.
        assert test_client.get("/metrics").status_code == 200


def test_metrics_count_requests_by_route_template_and_status(client: TestClient):
    created = client.post(
        "/applications",
        json={"name": unique_name("metrics"), "description": "Тест метрик"},
    )
    assert created.status_code == 201
    application_id = created.json()["application_id"]
    assert client.get(f"/applications/{application_id}").status_code == 200

    metrics_body = client.get("/metrics").text
    assert (
        'http_request_duration_seconds_count{endpoint="/applications/{application_id}",'
        'method="GET",status="200"}'
    ) in metrics_body
    assert application_id not in metrics_body


def test_unmatched_route_uses_unmatched_label(client: TestClient):
    response = client.get("/no-such-route/12345")
    assert response.status_code == 404

    metrics_body = client.get("/metrics").text
    assert (
        'http_request_duration_seconds_count{endpoint="unmatched",method="GET",status="404"}'
    ) in metrics_body
    assert "12345" not in metrics_body


def test_service_error_returns_code_and_details(database_url: str):
    app: FastAPI = create_app(PostgresAuthDatabase(database_url), token_key=TEST_TOKEN_KEY)

    @app.get("/test-error")
    def fail() -> None:
        raise ServiceError("example_refused", 409, {"reason": "name_taken"})

    with TestClient(app) as test_client:
        response = test_client.get("/test-error")
        assert response.status_code == 409
        assert response.json() == {"code": "example_refused", "reason": "name_taken"}


def test_validation_error_does_not_leak_input_values(
    database_url: str, caplog: pytest.LogCaptureFixture
):
    app: FastAPI = create_app(PostgresAuthDatabase(database_url), token_key=TEST_TOKEN_KEY)

    class Body(BaseModel):
        count: int

    @app.post("/test-validation")
    def endpoint(body: Body) -> dict:
        return {"count": body.count}

    secret_value = "super-secret-value-not-for-logs"
    with TestClient(app) as test_client, caplog.at_level(logging.DEBUG):
        response = test_client.post("/test-validation", json={"count": secret_value})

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
    monkeypatch.setenv("AUTH_DATABASE_URL", "postgresql+psycopg://auth:auth@localhost:5442/auth")
    monkeypatch.setenv("AUTH_DATABASE_CONNECT_TIMEOUT", "10")
    monkeypatch.setenv("AUTH_TOKEN_KEY", "x" * 32)
    monkeypatch.setenv("AUTH_TOKEN_TTL", "1800")
    monkeypatch.setenv("AUTH_RECOVERY_MODE", "true")
    monkeypatch.setenv("AUTH_HOST", "0.0.0.0")
    monkeypatch.setenv("AUTH_PORT", "8080")
    monkeypatch.setenv("AUTH_LOG_LEVEL", "DEBUG")

    settings = Settings()

    assert settings.database_url == "postgresql+psycopg://auth:auth@localhost:5442/auth"
    assert settings.database_connect_timeout == 10
    assert settings.token_key.get_secret_value() == "x" * 32
    assert settings.token_ttl == 1800
    assert settings.recovery_mode is True
    assert settings.host == "0.0.0.0"
    assert settings.port == 8080
    assert settings.log_level == "DEBUG"
