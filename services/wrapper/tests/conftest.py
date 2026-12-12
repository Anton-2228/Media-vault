import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from testcontainers.community.postgres import PostgresContainer

from wrapper.database.postgres import PostgresDatabase
from wrapper.main import create_app

POSTGRES_IMAGE = "postgres:18-alpine"


def migrate(database_url: str) -> None:
    config = Config(Path(__file__).parents[1] / "alembic.ini")
    config.set_main_option("sqlalchemy.url", database_url)
    command.upgrade(config, "head")


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    """Настоящий PostgreSQL: пустая база, к которой применены миграции сервиса."""
    with PostgresContainer(POSTGRES_IMAGE, driver="psycopg") as postgres:
        url = postgres.get_connection_url()
        migrate(url)
        yield url


@pytest.fixture(scope="session")
def client(database_url: str) -> Iterator[TestClient]:
    # Внутри `with` все запросы идут в одном цикле событий, в том числе из разных потоков.
    # Без него на каждый запрос создавался бы свой цикл, а соединения пула привязаны к циклу.
    with TestClient(create_app(PostgresDatabase(database_url))) as client:
        yield client


def new_operation(**overrides: object) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "type": "upload",
        "params": {"source": "telegram/chat", "name": "photo.jpg"},
        "client_id": str(uuid.uuid4()),
        "client_name": "telegram-collector",
        "deadline": "2030-01-01T00:00:00Z",
    } | overrides


@pytest.fixture
def operation(client: TestClient) -> dict:
    """Операция в состоянии `created`, версия 1, шагов нет."""
    response = client.post("/operations", json=new_operation())
    assert response.status_code == 201
    return response.json()
