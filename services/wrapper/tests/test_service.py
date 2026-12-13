import json
import logging
from pathlib import Path

from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from conftest import POSTGRES_IMAGE, RecordingReporter, migrate, new_operation
from fastapi.testclient import TestClient
from sqlalchemy import NullPool, create_engine
from testcontainers.community.postgres import PostgresContainer

from wrapper.database.models import Base
from wrapper.database.postgres import PostgresDatabase
from wrapper.logs import JsonFormatter
from wrapper.main import create_app
from wrapper.storage.local import LocalDiskStorage


def test_stopped_database_gives_storage_unavailable(tmp_path: Path):
    postgres = PostgresContainer(POSTGRES_IMAGE, driver="psycopg").start()
    database = PostgresDatabase(postgres.get_connection_url(), connect_timeout=2)
    with TestClient(
        create_app(database, LocalDiskStorage(tmp_path), RecordingReporter())
    ) as client:
        try:
            migrate(postgres.get_connection_url())
            body = new_operation()
            # В пуле теперь есть соединение, которое умрет вместе с базой.
            assert client.post("/operations", json=body).status_code == 201
        finally:
            postgres.stop()

        for response in (
            client.get(f"/operations/{body['id']}"),
            client.post("/operations", json=new_operation()),
        ):
            assert response.status_code == 503
            assert response.json() == {"code": "storage_unavailable"}


def test_migrations_produce_the_schema_the_models_describe(database_url: str):
    with create_engine(database_url, poolclass=NullPool).connect() as connection:
        difference = compare_metadata(MigrationContext.configure(connection), Base.metadata)

    assert difference == []


def test_metrics_count_requests_by_route_template_and_status(client: TestClient, operation: dict):
    client.get(f"/operations/{operation['id']}")

    metrics = client.get("/metrics").text

    assert (
        'http_request_duration_seconds_count{endpoint="/operations/{operation_id}",'
        'method="GET",status="200"}'
    ) in metrics
    assert operation["id"] not in metrics


def test_log_record_is_json_with_the_operation_id():
    record = logging.makeLogRecord(
        {"name": "wrapper", "levelname": "INFO", "msg": "step %s", "args": ("recorded",)}
        | {"operation_id": "6f1c"}
    )

    entry = json.loads(JsonFormatter().format(record))

    assert entry["message"] == "step recorded"
    assert entry["level"] == "INFO"
    assert entry["operation_id"] == "6f1c"
