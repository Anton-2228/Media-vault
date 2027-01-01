import json
import logging
import uuid

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from conftest import POSTGRES_IMAGE, RecordingProducer, alembic_config, make_settings, migrate
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlalchemy import NullPool, create_engine
from testcontainers.community.postgres import PostgresContainer

from subscriptions.api.errors import ServiceError
from subscriptions.database.dto import ChangeType, SubscriptionFilters
from subscriptions.database.errors import SubscriptionNotFoundError
from subscriptions.database.models import Base
from subscriptions.database.postgres import PostgresSubscriptionsDatabase
from subscriptions.logs import JsonFormatter
from subscriptions.main import create_app
from subscriptions.settings import Settings


def test_migrations_produce_the_schema_the_models_describe(database_url: str):
    with create_engine(database_url, poolclass=NullPool).connect() as connection:
        difference = compare_metadata(MigrationContext.configure(connection), Base.metadata)

    assert difference == []


def test_migrations_upgrade_downgrade_and_upgrade_on_empty_database():
    with PostgresContainer(POSTGRES_IMAGE, driver="psycopg") as postgres:
        config = alembic_config(postgres.get_connection_url())
        command.upgrade(config, "head")
        command.downgrade(config, "base")
        command.upgrade(config, "head")

        with create_engine(postgres.get_connection_url(), poolclass=NullPool).connect() as conn:
            assert compare_metadata(MigrationContext.configure(conn), Base.metadata) == []


def test_stopped_database_gives_database_unavailable(caplog: pytest.LogCaptureFixture):
    postgres = PostgresContainer(POSTGRES_IMAGE, driver="psycopg").start()
    database = PostgresSubscriptionsDatabase(postgres.get_connection_url(), connect_timeout=2)
    app = create_app(database, RecordingProducer(), make_settings(postgres.get_connection_url()))
    subscriber_id = uuid.uuid4()

    @app.post("/test-db-write")
    def write_subscription() -> dict:
        created = app.state.database.create_subscription(
            subscription_id=uuid.uuid4(),
            subscriber_id=subscriber_id,
            change_type=ChangeType.ADDED,
            filters=SubscriptionFilters(),
        )
        return {"id": str(created.id)}

    @app.get("/test-db-read")
    def read_subscriptions() -> dict:
        items = app.state.database.list_subscriptions(subscriber_id)
        return {"count": len(items)}

    with TestClient(app) as test_client:
        try:
            migrate(postgres.get_connection_url())
            # В пуле появляется живое соединение, которое умрет вместе с базой.
            created = test_client.post("/test-db-write")
            assert created.status_code == 200
        finally:
            postgres.stop()

        with caplog.at_level(logging.ERROR):
            for response in (
                test_client.get("/test-db-read", headers={"X-Client-Id": str(subscriber_id)}),
                test_client.post("/test-db-write", headers={"X-Client-Id": str(subscriber_id)}),
            ):
                assert response.status_code == 503
                assert response.json() == {"code": "database_unavailable"}

        formatted = [json.loads(JsonFormatter().format(record)) for record in caplog.records]
        assert any(
            entry["level"] == "ERROR" and entry.get("client_id") == str(subscriber_id)
            for entry in formatted
        )

        # /metrics продолжает отвечать 200 даже при недоступной БД.
        assert test_client.get("/metrics").status_code == 200


def test_subscription_not_found_returns_404(database_url: str):
    app: FastAPI = create_app(
        PostgresSubscriptionsDatabase(database_url),
        RecordingProducer(),
        make_settings(database_url),
    )

    @app.get("/test-not-found")
    def missing() -> None:
        raise SubscriptionNotFoundError(uuid.uuid4())

    with TestClient(app) as test_client:
        response = test_client.get("/test-not-found")
        assert response.status_code == 404
        assert response.json() == {"code": "not_found"}


def test_metrics_count_requests_by_route_template_and_status(client: TestClient):
    response = client.get("/metrics")
    assert response.status_code == 200

    # Первый запрос к /metrics уже учтен в гистограмме.
    metrics_body = client.get("/metrics").text
    assert (
        'http_request_duration_seconds_count{endpoint="/metrics",method="GET",status="200"}'
    ) in metrics_body


def test_unmatched_route_uses_unmatched_label(client: TestClient):
    response = client.get("/no-such-route/12345")
    assert response.status_code == 404

    metrics_body = client.get("/metrics").text
    assert (
        'http_request_duration_seconds_count{endpoint="unmatched",method="GET",status="404"}'
    ) in metrics_body
    assert "12345" not in metrics_body


def test_service_error_returns_code_and_details(database_url: str):
    app: FastAPI = create_app(
        PostgresSubscriptionsDatabase(database_url),
        RecordingProducer(),
        make_settings(database_url),
    )

    @app.get("/test-error")
    def fail() -> None:
        raise ServiceError("example_refused", 409, {"reason": "conflict"})

    with TestClient(app) as test_client:
        response = test_client.get("/test-error")
        assert response.status_code == 409
        assert response.json() == {"code": "example_refused", "reason": "conflict"}


def test_validation_error_does_not_leak_input_values(
    database_url: str, caplog: pytest.LogCaptureFixture
):
    app: FastAPI = create_app(
        PostgresSubscriptionsDatabase(database_url),
        RecordingProducer(),
        make_settings(database_url),
    )

    class Body(BaseModel):
        count: int

    @app.post("/test-validation")
    def endpoint(body: Body) -> dict:
        return {"count": body.count}

    secret_value = "super-secret-value-not-for-logs"
    with TestClient(app) as test_client, caplog.at_level(logging.DEBUG):
        response = test_client.post(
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
            "name": "subscriptions",
            "levelname": "INFO",
            "msg": "event %s",
            "args": ("matched",),
        }
        | {"client_id": "9a2e", "operation_id": "op-42"}
    )

    entry = json.loads(JsonFormatter().format(record))

    assert entry["message"] == "event matched"
    assert entry["level"] == "INFO"
    assert entry["client_id"] == "9a2e"
    assert entry["operation_id"] == "op-42"


def test_settings_read_subscriptions_env_prefix(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv(
        "SUBSCRIPTIONS_DATABASE_URL",
        "postgresql+psycopg://subscriptions:subscriptions@localhost:5443/subscriptions",
    )
    monkeypatch.setenv("SUBSCRIPTIONS_DATABASE_CONNECT_TIMEOUT", "10")
    monkeypatch.setenv("SUBSCRIPTIONS_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    monkeypatch.setenv("SUBSCRIPTIONS_KAFKA_MAX_MESSAGE_BYTES", "8388608")
    monkeypatch.setenv("SUBSCRIPTIONS_EVENTS_TOPIC", "custom-events")
    monkeypatch.setenv("SUBSCRIPTIONS_NOTIFICATIONS_TOPIC", "custom-notifications")
    monkeypatch.setenv("SUBSCRIPTIONS_CONSUMER_GROUP", "custom-group")
    monkeypatch.setenv("SUBSCRIPTIONS_HOST", "0.0.0.0")
    monkeypatch.setenv("SUBSCRIPTIONS_PORT", "8080")
    monkeypatch.setenv("SUBSCRIPTIONS_LOG_LEVEL", "DEBUG")

    settings = Settings()

    assert (
        settings.database_url
        == "postgresql+psycopg://subscriptions:subscriptions@localhost:5443/subscriptions"
    )
    assert settings.database_connect_timeout == 10
    assert settings.kafka_bootstrap_servers == "127.0.0.1:19092"
    assert settings.kafka_max_message_bytes == 8388608
    assert settings.events_topic == "custom-events"
    assert settings.notifications_topic == "custom-notifications"
    assert settings.consumer_group == "custom-group"
    assert settings.host == "0.0.0.0"
    assert settings.port == 8080
    assert settings.log_level == "DEBUG"
