from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from testcontainers.community.postgres import PostgresContainer

from subscriptions.database.postgres import PostgresSubscriptionsDatabase
from subscriptions.main import create_app

POSTGRES_IMAGE = "postgres:18-alpine"


def alembic_config(database_url: str) -> Config:
    config = Config(Path(__file__).parents[1] / "alembic.ini")
    config.set_main_option("sqlalchemy.url", database_url)
    return config


def migrate(database_url: str) -> None:
    command.upgrade(alembic_config(database_url), "head")


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    """Настоящий PostgreSQL: пустая база, к которой применены миграции сервиса."""
    with PostgresContainer(POSTGRES_IMAGE, driver="psycopg") as postgres:
        url = postgres.get_connection_url()
        migrate(url)
        yield url


@pytest.fixture(scope="session")
def database(database_url: str) -> Iterator[PostgresSubscriptionsDatabase]:
    db = PostgresSubscriptionsDatabase(database_url)
    try:
        yield db
    finally:
        db.close()


@pytest.fixture(scope="session")
def client(database_url: str) -> Iterator[TestClient]:
    app = create_app(PostgresSubscriptionsDatabase(database_url))
    with TestClient(app) as test_client:
        yield test_client
