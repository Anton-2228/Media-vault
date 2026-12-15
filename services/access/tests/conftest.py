import json
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

import httpx2 as httpx
import pytest
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.kafka import KafkaSendError, Producer
from access.main import create_app
from access.owner import OwnerActions
from access.policy import AccessPolicy, AllowAllPolicy
from access.results import ResultConsumer
from access.settings import Settings
from access.tokens import TokenSigner
from access.wrapper_client import HttpWrapperClient

TOKEN_KEY = "media-vault-access-test-token-signing-key"
CLIENT_ID = str(uuid.uuid4())
CLIENT_NAME = "Телеграм-сборщик"
SHA256 = "AB" * 32


def client_headers(client_id: str = CLIENT_ID, name: str = CLIENT_NAME) -> dict[str, str]:
    """Заголовки, которые gateway ставит по ответу сервиса авторизации."""
    return {"X-Client-Id": client_id, "X-Client-Name": quote(name)}


def upload_body(client: TestClient, **overrides) -> dict:
    """Тело создания загрузки с только что выданным id."""
    response = client.post("/operation-ids")
    assert response.status_code == 201
    return {
        "operation_id": response.json()["operation_id"],
        "source": ["telegram", "чат"],
        "name": "фото.jpg",
        "keep_name": True,
        "size": 3,
        "sha256": SHA256,
        "metadata": {"caption": "привет"},
    } | overrides


class RecordingProducer(Producer):
    """Заглушка кафки: запоминает отправленные сообщения или, если `down`, отказывает."""

    def __init__(self) -> None:
        self.messages: list[tuple[str, uuid.UUID, dict]] = []
        self.down = False

    def send(self, topic: str, key: uuid.UUID, message: dict) -> None:
        if self.down:
            raise KafkaSendError("broker is unreachable")
        self.messages.append((topic, key, message))

    def close(self) -> None:
        pass


def wrapper_client(wrapper: FakeWrapper) -> HttpWrapperClient:
    """Настоящий HTTP-клиент обертки, который ходит в заглушку."""
    return HttpWrapperClient(
        httpx.Client(base_url="http://wrapper:8000", transport=httpx.MockTransport(wrapper.handle))
    )


def result_consumer(
    wrapper: FakeWrapper, producer: Producer, settings: Settings, bootstrap: str = "kafka:9092"
) -> ResultConsumer:
    """Консьюмер результатов, который ходит в заглушку обертки. Без `start()` брокер не нужен:
    `handle()` обрабатывает тело сообщения сам."""
    client = wrapper_client(wrapper)
    return ResultConsumer(
        client,
        OwnerActions.from_settings(client, producer, settings),
        bootstrap_servers=bootstrap,
        group=settings.consumer_group,
        topic=settings.results_topic,
        max_message_bytes=settings.kafka_max_message_bytes,
        retry_pause=0.2,
    )


METADATA_PATH = "metadata/telegram/чат/фото.jpg.json"


def upload_in(wrapper: FakeWrapper, state: str, *, in_state_for: float = 0) -> dict:
    """Загрузка, переданная целиком и доведенная до `state` `in_state_for` секунд назад: имя
    зарезервировано, id файла заблокирован, шаг результата передачи записан, json записан."""
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())
    now = datetime.now(UTC)
    operation = {
        "id": operation_id,
        "type": "upload",
        "state": state,
        "version": 4,
        "params": {
            "source": ["telegram", "чат"],
            "name": "фото.jpg",
            "stored_name": "фото.jpg",
            "file_id": file_id,
            "temp_path": f"temp/{operation_id}/фото.jpg",
        },
        "client_id": CLIENT_ID,
        "client_name": CLIENT_NAME,
        "deadline": now.isoformat(),
        "state_changed_at": (now - timedelta(seconds=in_state_for)).isoformat(),
        "attempts": 0,
        "resends": 0,
        "next_attempt_at": None,
        "trash_cleaned": False,
    }
    wrapper.operations[operation_id] = operation
    wrapper.steps[operation_id] = [
        {
            "id": str(uuid.uuid4()),
            "number": 1,
            "data": {"type": "transfer_result", "result": "completed"},
        }
    ]
    wrapper.reservations[("telegram/чат", "фото.jpg")] = operation_id
    wrapper.locks[file_id] = operation_id
    content = {"system": {"file_id": file_id}, "custom": {CLIENT_ID: {"caption": "привет"}}}
    wrapper.files[METADATA_PATH] = json.dumps(content, ensure_ascii=False).encode()
    return operation


def result(operation: dict, state: str | None = None) -> bytes:
    """Тело результата задания, каким его шлет сервис обработки."""
    state = state or operation["state"]
    return json.dumps(
        {"format_version": 1, "operation_id": operation["id"], "state": state}
    ).encode()


def build_client(
    wrapper: FakeWrapper,
    settings: Settings,
    policy: AccessPolicy | None = None,
    producer: Producer | None = None,
) -> TestClient:
    """Сервис доступа, который ходит в заглушку обертки настоящим HTTP-клиентом."""
    app = create_app(
        wrapper_client(wrapper),
        TokenSigner(TOKEN_KEY.encode()),
        policy or AllowAllPolicy(),
        producer or RecordingProducer(),
        settings,
    )
    return TestClient(app, headers=client_headers())


@pytest.fixture
def wrapper() -> FakeWrapper:
    return FakeWrapper()


@pytest.fixture
def settings() -> Settings:
    return Settings(token_key=TOKEN_KEY)


@pytest.fixture
def producer() -> RecordingProducer:
    return RecordingProducer()


@pytest.fixture
def client(
    wrapper: FakeWrapper, settings: Settings, producer: RecordingProducer
) -> Iterator[TestClient]:
    with build_client(wrapper, settings, producer=producer) as client:
        yield client
