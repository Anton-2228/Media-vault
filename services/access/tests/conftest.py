import uuid
from collections.abc import Iterator
from urllib.parse import quote

import httpx2 as httpx
import pytest
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.kafka import KafkaSendError, Producer
from access.main import create_app
from access.policy import AccessPolicy, AllowAllPolicy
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
