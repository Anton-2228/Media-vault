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

from notifier.database.models import NotificationModel
from notifier.database.postgres import PostgresNotifierDatabase
from notifier.main import create_app
from notifier.settings import Settings
from notifier.signals import SignalPublisher, SignalPublishError

POSTGRES_IMAGE = "postgres:18-alpine"


class RecordingSignalPublisher(SignalPublisher):
    """Заглушка отправителя сигналов Redis pub/sub для модульных тестов."""

    def __init__(self) -> None:
        self.ready_signals: list[UUID] = []
        self.close_signals: list[UUID] = []
        self.down = False
        self.closed = False

    def publish_notifications_ready(self, subscriber_id: UUID) -> None:
        if self.down:
            raise SignalPublishError("redis down")
        self.ready_signals.append(subscriber_id)

    def publish_close_connections(self, subscriber_id: UUID) -> None:
        if self.down:
            raise SignalPublishError("redis down")
        self.close_signals.append(subscriber_id)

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
def database(database_url: str) -> Iterator[PostgresNotifierDatabase]:
    db = PostgresNotifierDatabase(database_url)
    try:
        yield db
    finally:
        db.close()


@pytest.fixture
def clean_database(
    database_url: str, database: PostgresNotifierDatabase
) -> Iterator[PostgresNotifierDatabase]:
    """Очищает таблицу уведомлений до и после теста."""
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as connection:
            connection.execute(delete(NotificationModel))
        yield database
    finally:
        with engine.begin() as connection:
            connection.execute(delete(NotificationModel))
        engine.dispose()


@pytest.fixture(scope="session")
def client(database_url: str) -> Iterator[TestClient]:
    app = create_app(
        PostgresNotifierDatabase(database_url),
        RecordingSignalPublisher(),
        make_settings(database_url),
    )
    with TestClient(app) as test_client:
        yield test_client
