import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import NullPool, create_engine, text
from testcontainers.community.postgres import PostgresContainer

from wrapper.access_client import AbortReason, TransferAction, TransferReporter, TransferResult
from wrapper.database.postgres import PostgresDatabase
from wrapper.main import create_app
from wrapper.storage.local import LocalDiskStorage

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
def storage_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Корень хранилища на локальном диске, с которым работает `client`."""
    return tmp_path_factory.mktemp("storage")


class RecordingReporter(TransferReporter):
    """Заглушка сервиса доступа к файлам: запоминает сообщения о результате передачи."""

    def __init__(self) -> None:
        self.messages: list[
            tuple[uuid.UUID, TransferAction, TransferResult, AbortReason | None, uuid.UUID | None]
        ] = []

    async def report(
        self,
        operation_id: uuid.UUID,
        action: TransferAction,
        result: TransferResult,
        reason: AbortReason | None = None,
        file_id: uuid.UUID | None = None,
    ) -> None:
        self.messages.append((operation_id, action, result, reason, file_id))

    async def close(self) -> None:
        pass

    def about(self, operation_id: uuid.UUID | str) -> list[tuple]:
        """Сообщения об одной операции: заглушка общая на все тесты."""
        return [message for message in self.messages if str(message[0]) == str(operation_id)]


@pytest.fixture(scope="session")
def reporter() -> RecordingReporter:
    return RecordingReporter()


@pytest.fixture(scope="session")
def client(
    database_url: str, storage_root: Path, reporter: RecordingReporter
) -> Iterator[TestClient]:
    # Внутри `with` все запросы идут в одном цикле событий, в том числе из разных потоков.
    # Без него на каждый запрос создавался бы свой цикл, а соединения пула привязаны к циклу.
    app = create_app(PostgresDatabase(database_url), LocalDiskStorage(storage_root), reporter)
    with TestClient(app) as client:
        yield client


def new_operation(**overrides: object) -> dict:
    """Тело создания операции. Тип по умолчанию — чтение: ему не нужен выданный id."""
    return {
        "id": str(uuid.uuid4()),
        "type": "metadata_query",
        "params": {"source": "telegram/chat", "name": "photo.jpg"},
        "client_id": str(uuid.uuid4()),
        "client_name": "telegram-collector",
        "deadline": "2030-01-01T00:00:00Z",
    } | overrides


def issue(client: TestClient, body: dict, expires_at: str = "2030-01-01T00:00:00Z"):
    """Выдать id из тела создания тому же сервису-пользователю."""
    return client.post(
        "/issued-ids",
        json={"id": body["id"], "client_id": body["client_id"], "expires_at": expires_at},
    )


def walk(client: TestClient, operation: dict, *states: str) -> dict:
    """Провести операцию по состояниям. В конечные ведут примитивы завершения и отката."""
    endpoints = {"completed": "complete", "rolled_back": "roll-back"}
    for state in states:
        path = endpoints.get(state, "transition")
        response = client.post(
            f"/operations/{operation['id']}/{path}",
            json={"expected_state": operation["state"], "expected_version": operation["version"]}
            | ({"new_state": state} if path == "transition" else {}),
        )
        assert response.status_code == 200, response.json()
        operation = response.json()
    return operation


@pytest.fixture
def operation(client: TestClient) -> dict:
    """Загрузка в состоянии `created`, версия 1, без шагов, резервирований и блокировок."""
    body = new_operation(type="upload")
    assert issue(client, body).status_code == 201
    response = client.post("/operations", json=body)
    assert response.status_code == 201
    return response.json()


def new_name() -> dict:
    return {"source": f"telegram/{uuid.uuid4()}", "name": "photo.jpg"}


@pytest.fixture
def indexed(database_url: str):
    """Добавляет индексную запись напрямую: примитиву 7 нужна операция, которая ее запишет."""
    engine = create_engine(database_url, poolclass=NullPool)

    def add(name: dict | None = None) -> tuple[str, dict]:
        file_id, name = str(uuid.uuid4()), name or new_name()
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO metadata_index VALUES (:file_id, :source, :name, 'jpg', "
                    "'file_storage/' || :source || '/' || :name, 'metadata/x.json', 1, 'hash', "
                    ":client, :client, now(), now())"
                ),
                {"file_id": file_id, "client": str(uuid.uuid4())} | name,
            )
        return file_id, name

    yield add
    engine.dispose()
