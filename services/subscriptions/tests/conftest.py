from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import NullPool, create_engine, delete
from testcontainers.community.postgres import PostgresContainer

from subscriptions.database.models import SubscriptionModel
from subscriptions.database.postgres import PostgresSubscriptionsDatabase
from subscriptions.kafka import KafkaSendError, Producer
from subscriptions.main import create_app
from subscriptions.settings import Settings

POSTGRES_IMAGE = "postgres:18-alpine"


class RecordingProducer(Producer):
    """Заглушка продьюсера кафки для тестов, не требующих живого брокера."""

    def __init__(self) -> None:
        self.messages: list[tuple[str, UUID, dict[str, Any]]] = []
        self.down = False
        self.fail_after: int | None = None
        self.closed = False

    def send(self, topic: str, key: UUID, message: dict[str, Any]) -> None:
        if self.down:
            raise KafkaSendError("kafka down")
        if self.fail_after is not None and len(self.messages) >= self.fail_after:
            raise KafkaSendError("kafka failed mid-batch")
        self.messages.append((topic, key, message))

    def close(self) -> None:
        self.closed = True


def make_settings(database_url: str, **overrides: Any) -> Settings:
    return Settings(database_url=database_url, **overrides)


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


@pytest.fixture
def clean_database(
    database_url: str, database: PostgresSubscriptionsDatabase
) -> Iterator[PostgresSubscriptionsDatabase]:
    """Очищает таблицу подписок до и после теста."""
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as connection:
            connection.execute(delete(SubscriptionModel))
        yield database
    finally:
        with engine.begin() as connection:
            connection.execute(delete(SubscriptionModel))
        engine.dispose()


@pytest.fixture(scope="session")
def client(database_url: str) -> Iterator[TestClient]:
    app = create_app(
        PostgresSubscriptionsDatabase(database_url),
        RecordingProducer(),
        make_settings(database_url),
    )
    with TestClient(app) as test_client:
        yield test_client
