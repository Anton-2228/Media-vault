"""Общее для сквозных тестов: клиент вместо gateway, чтения обертки и топика событий.

Система поднята корневым compose. Тесты работают с ней только через сетевые интерфейсы:
сервис доступа, обертку и кафку. Адреса — из переменных окружения, см. `README.md`. Сценарии
сбоев, кроме того, останавливают и запускают сервисы корневого compose (`Compose`).
"""

import json
import os
import subprocess
import time
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote
from uuid import uuid4

import httpx2 as httpx
import pytest
from confluent_kafka import Consumer, KafkaException, TopicPartition

ACCESS_URL = os.environ.get("E2E_ACCESS_URL", "http://127.0.0.1:8002")
WRAPPER_URL = os.environ.get("E2E_WRAPPER_URL", "http://127.0.0.1:8001")
PROCESSING_URL = os.environ.get("E2E_PROCESSING_URL", "http://127.0.0.1:8003")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("E2E_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
EVENTS_TOPIC = os.environ.get("E2E_EVENTS_TOPIC", "file-events")
# Сколько ждать, пока операция дойдет до конечного состояния, секунды.
TIMEOUT = float(os.environ.get("E2E_TIMEOUT", "60"))
# Корень репозитория: там лежит корневой docker-compose.yml.
ROOT = Path(__file__).resolve().parents[2]

FINAL_STATES = {"completed", "rolled_back", "failed", "needs_intervention"}
# Заголовки из ответа проверки токена, которые gateway ставит в запрос к обертке.
TRANSFER_HEADERS = (
    "X-Operation-Id",
    "X-Transfer-Action",
    "X-Transfer-Path",
    "X-Transfer-Size",
    "X-Transfer-Sha256",
)
DOWNLOAD_HEADERS = ("X-Operation-Id", "X-Transfer-Action", "X-Transfer-Path", "X-Transfer-File-Id")


class Gateway:
    """Клиент вместо gateway до шага 7.1 (раздел «Тесты» в `ROADMAP.md`).

    Сам ставит заголовки сервиса-пользователя, которые gateway ставит по ответу сервиса
    авторизации. Загрузку и скачивание ведет так же, как gateway: проверка одноразового токена
    в сервисе доступа, затем запрос в обертку с заголовками из ответа проверки.
    """

    def __init__(self, access: httpx.Client, wrapper: httpx.Client, client_name: str) -> None:
        self._access = access
        self._wrapper = wrapper
        self.client_id = str(uuid4())
        self.client_name = client_name
        self._headers = {"X-Client-Id": self.client_id, "X-Client-Name": quote(client_name)}

    def get(self, path: str) -> httpx.Response:
        return self._access.get(path, headers=self._headers)

    def post(self, path: str, **kwargs: Any) -> httpx.Response:
        return self._access.post(path, headers=self._headers, **kwargs)

    def issue_id(self) -> str:
        response = self.post("/operation-ids")
        assert response.status_code == 201, response.text
        return response.json()["operation_id"]

    def check(self, token: str, content: bytes) -> httpx.Response:
        """Проверка одноразового токена загрузки, как ее вызывает gateway."""
        # Проверка получает заголовки исходного запроса, в том числе его Content-Length.
        return self._access.put(
            "/ext-authz/transfers/upload", headers={"X-Transfer-Token": token}, content=content
        )

    def upload(
        self, token: str, content: bytes, sent: Iterable[bytes] | None = None
    ) -> httpx.Response:
        """Ответ проверки токена, если она отказала, иначе ответ обертки на прием файла.

        `sent` — тело, которое дошло до обертки вместо `content`, например оборванное.
        """
        check = self.check(token, content)
        if check.status_code != 200:
            return check
        return self.send(check, content if sent is None else sent)

    def send(self, check: httpx.Response, body: bytes | Iterable[bytes]) -> httpx.Response:
        """Тело файла в обертку с заголовками из ответа успешной проверки токена."""
        headers = {name: check.headers[name] for name in TRANSFER_HEADERS}
        return self._wrapper.put("/transfers/upload", headers=headers, content=body)

    def download(self, token: str) -> httpx.Response:
        """Ответ проверки токена скачивания, если она отказала, иначе ответ обертки с файлом."""
        check = self._access.get(
            "/ext-authz/transfers/download", headers={"X-Transfer-Token": token}
        )
        if check.status_code != 200:
            return check
        headers = {name: check.headers[name] for name in DOWNLOAD_HEADERS}
        return self._wrapper.get("/transfers/download", headers=headers)

    def wait_until_final(self, operation_id: str) -> str:
        """Состояние операции, как только оно конечное, или последнее по истечении срока."""
        deadline = time.monotonic() + TIMEOUT
        while True:
            response = self.get(f"/operations/{operation_id}")
            assert response.status_code == 200, response.text
            state = response.json()["state"]
            if state in FINAL_STATES or time.monotonic() > deadline:
                return state
            time.sleep(0.2)


class Wrapper:
    """Ответы обертки, которыми тесты проверяют хранилище и базу знаний."""

    def __init__(self, http: httpx.Client) -> None:
        self._http = http

    def operation(self, operation_id: str) -> dict[str, Any]:
        """Операция целиком: `params`, `deadline` и остальное, контракт — `README.md` обертки."""
        response = self._http.get(f"/operations/{operation_id}")
        assert response.status_code == 200, response.text
        return response.json()

    def steps(self, operation_id: str) -> list[dict[str, Any]]:
        response = self._http.get(f"/operations/{operation_id}/steps")
        assert response.status_code == 200, response.text
        return response.json()

    def file_info(self, path: str) -> dict[str, Any]:
        response = self._http.post("/storage/file-info", json={"path": path, "sha256": True})
        assert response.status_code == 200, response.text
        return response.json()

    def read(self, path: str) -> bytes:
        response = self._http.post("/storage/read", json={"path": path})
        assert response.status_code == 200, response.text
        return response.content

    def read_json(self, path: str) -> dict[str, Any]:
        return json.loads(self.read(path))

    def index_entry(self, file_id: str) -> dict[str, Any] | None:
        """Индексная запись файла из поиска по индексу, `None` — файла в индексе нет."""
        response = self._http.post("/index/search", json={"file_ids": [file_id]})
        assert response.status_code == 200, response.text
        entries = response.json()["entries"]
        return entries[0] if entries else None

    def conflicts(self, file_id: str, source: list[str], name: str) -> dict[str, list]:
        """Конфликты, с которыми обертка отказала бы операции над этим файлом и именем.

        Читать индекс, резервирования и блокировки напрямую обертка не дает, поэтому вопрос
        задается пробной операцией чтения: она резервирует имя и блокирует файл. Обертка
        проверяет это одной транзакцией и при любом конфликте ничего не создает. Без
        конфликтов пробная операция создана, и примитив 5 сразу снимает ее резервирование
        и блокировку.
        """
        response = self._http.post(
            "/operations",
            json={
                "id": str(uuid4()),
                "type": "metadata_query",
                "client_id": str(uuid4()),
                "client_name": "e2e",
                "deadline": (datetime.now(UTC) + timedelta(minutes=1)).isoformat(),
                "reserve_names": [{"source": "/".join(source), "name": name}],
                "lock_existing_files": [file_id],
            },
        )
        if response.status_code == 201:
            probe = response.json()
            completed = self._http.post(
                f"/operations/{probe['id']}/complete",
                json={"expected_state": "created", "expected_version": probe["version"]},
            )
            assert completed.status_code == 200, completed.text
            return {"names_taken": [], "files_locked": [], "files_not_found": []}
        assert response.status_code == 409, response.text
        return response.json()["conflicts"]


class Events:
    """Топик событий об изменениях, контракт — `README.md` сервиса доступа."""

    def of_operation(self, operation_id: str) -> list[dict[str, Any]]:
        """Все события операции, которые лежат в топике сейчас.

        Событие публикуется до перевода в «завершена», поэтому после завершения оно уже в
        топике. Топик читается с начала до текущего конца каждой партиции.
        """
        consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": "e2e",
                "enable.auto.commit": False,
            }
        )
        try:
            ends: dict[int, int] = {}
            starts = []
            topic = consumer.list_topics(EVENTS_TOPIC, timeout=10).topics[EVENTS_TOPIC]
            for partition in topic.partitions:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(EVENTS_TOPIC, partition), timeout=10
                )
                if high > low:
                    ends[partition] = high
                    starts.append(TopicPartition(EVENTS_TOPIC, partition, low))
            consumer.assign(starts)
            events = []
            pending = set(ends)
            while pending:
                message = consumer.poll(10)
                assert message is not None, "топик событий не дочитан до конца"
                if message.error():
                    raise KafkaException(message.error())
                end = ends[message.partition()]
                if message.offset() < end and message.key() == operation_id.encode():
                    events.append(json.loads(message.value()))
                if message.offset() + 1 >= end:
                    pending.discard(message.partition())
            return events
        finally:
            consumer.close()


class Compose:
    """Сервисы корневого compose для сценариев сбоев: остановка, запуск, пауза, команда внутри
    контейнера. Что тест остановил или поставил на паузу, фикстура `compose` возвращает."""

    # Сервисы, которые после запуска готовы, когда отвечают на `/metrics`.
    _URLS = {"access": ACCESS_URL, "wrapper": WRAPPER_URL, "processing": PROCESSING_URL}

    def __init__(self) -> None:
        self._stopped: set[str] = set()
        self._paused: set[str] = set()

    def run(self, *args: str, check: bool = True) -> str:
        done = subprocess.run(
            ["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, check=False
        )
        assert done.returncode == 0 or not check, done.stderr
        return done.stdout

    def stop(self, service: str) -> None:
        """Штатная остановка: SIGTERM, через 10 секунд SIGKILL."""
        self.run("stop", service)
        self._stopped.add(service)

    def kill(self, service: str) -> None:
        """Падение: SIGKILL, сервис ничего не успевает доделать."""
        self.run("kill", service)
        self._stopped.add(service)

    def start(self, service: str) -> None:
        """Запустить и дождаться, пока сервис начнет отвечать."""
        self.run("start", service)
        self._stopped.discard(service)
        if service in self._URLS:
            _wait_ready(self._URLS[service])

    def pause(self, service: str) -> None:
        """Заморозить процессы контейнера: соединения принимаются, ответов нет."""
        self.run("pause", service)
        self._paused.add(service)

    def unpause(self, service: str) -> None:
        self.run("unpause", service)
        self._paused.discard(service)

    def exec(self, service: str, *command: str) -> str:
        return self.run("exec", "-T", service, *command)

    def setting(self, service: str, name: str) -> str | None:
        """Значение переменной окружения в контейнере сервиса, `None` — не задана."""
        return self.run("exec", "-T", service, "printenv", name, check=False).strip() or None

    def restore(self) -> None:
        for service in list(self._paused):
            self.unpause(service)
        for service in list(self._stopped):
            self.start(service)


def _wait_ready(url: str) -> None:
    deadline = time.monotonic() + TIMEOUT
    while True:
        try:
            if httpx.get(f"{url}/metrics", timeout=1).status_code == 200:
                return
        except httpx.TransportError:
            pass
        assert time.monotonic() < deadline, f"{url} не отвечает"
        time.sleep(0.2)


@pytest.fixture
def compose() -> Iterator[Compose]:
    compose = Compose()
    yield compose
    compose.restore()


@pytest.fixture
def wrapper_http() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=WRAPPER_URL, timeout=30) as client:
        yield client


@pytest.fixture
def gateway(wrapper_http: httpx.Client) -> Iterator[Gateway]:
    """Новый сервис-пользователь на каждый тест: чужие операции ему не видны."""
    with httpx.Client(base_url=ACCESS_URL, timeout=30) as access:
        yield Gateway(access, wrapper_http, "Сквозной тест")


@pytest.fixture
def wrapper(wrapper_http: httpx.Client) -> Wrapper:
    return Wrapper(wrapper_http)


@pytest.fixture
def events() -> Events:
    return Events()
