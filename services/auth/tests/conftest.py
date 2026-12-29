import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from testcontainers.community.postgres import PostgresContainer

from auth.database.postgres import PostgresAuthDatabase
from auth.main import create_app

POSTGRES_IMAGE = "postgres:18-alpine"
TEST_TOKEN_KEY = b"test-auth-token-signing-key-at-least-32-bytes"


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
    app = create_app(PostgresAuthDatabase(database_url), token_key=TEST_TOKEN_KEY)
    with TestClient(app) as test_client:
        yield test_client


def unique_name(prefix: str = "service") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"
