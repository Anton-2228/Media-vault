import uuid
from collections.abc import Iterator
from urllib.parse import quote

import httpx2 as httpx
import pytest
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.main import create_app
from access.policy import AccessPolicy, AllowAllPolicy
from access.settings import Settings
from access.tokens import TokenSigner
from access.wrapper_client import HttpWrapperClient

TOKEN_KEY = "media-vault-access-test-token-signing-key"
CLIENT_ID = str(uuid.uuid4())
CLIENT_NAME = "Телеграм-сборщик"


def client_headers(client_id: str = CLIENT_ID, name: str = CLIENT_NAME) -> dict[str, str]:
    """Заголовки, которые gateway ставит по ответу сервиса авторизации."""
    return {"X-Client-Id": client_id, "X-Client-Name": quote(name)}


def build_client(
    wrapper: FakeWrapper, settings: Settings, policy: AccessPolicy | None = None
) -> TestClient:
    """Сервис доступа, который ходит в заглушку обертки настоящим HTTP-клиентом."""
    http = httpx.Client(
        base_url="http://wrapper:8000", transport=httpx.MockTransport(wrapper.handle)
    )
    app = create_app(
        HttpWrapperClient(http),
        TokenSigner(TOKEN_KEY.encode()),
        policy or AllowAllPolicy(),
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
def client(wrapper: FakeWrapper, settings: Settings) -> Iterator[TestClient]:
    with build_client(wrapper, settings) as client:
        yield client
