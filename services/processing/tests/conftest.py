import hashlib
import threading
import uuid
from datetime import timedelta

import httpx2 as httpx
import pytest
from fake_wrapper import FakeWrapper

from processing.jobs import JobRunner, Outcome
from processing.kafka import KafkaSendError, Producer
from processing.wrapper_client import HttpWrapperClient

CLIENT_ID = "6f1c2a1e-1b0c-4d55-9f0a-2a7c1b9d0e11"
CLIENT_NAME = "Телеграм-сборщик"
CONTENT = b"jpeg bytes"
RESULTS_TOPIC = "processing-results"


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


def build_runner(
    wrapper: FakeWrapper, producer: Producer, max_duration: timedelta = timedelta(hours=1)
) -> JobRunner:
    """Сервис обработки, который ходит в заглушку обертки настоящим HTTP-клиентом."""
    http = httpx.Client(
        base_url="http://wrapper:8000", transport=httpx.MockTransport(wrapper.handle)
    )
    return JobRunner(
        HttpWrapperClient(http), producer, results_topic=RESULTS_TOPIC, max_duration=max_duration
    )


def add_upload(
    wrapper: FakeWrapper,
    *,
    operation_id: str | None = None,
    file_id: str | None = None,
    metadata: dict | None = None,
) -> str:
    """Операция загрузки в том виде, в каком ее оставляет сервис доступа: «в обработке», шаг 1 —
    результат передачи, файл во временном хранилище."""
    operation_id = operation_id or str(uuid.uuid4())
    name = "фото.jpg"
    params = {
        "source": ["telegram", "чат"],
        "name": name,
        "keep_name": True,
        "size": len(CONTENT),
        "sha256": hashlib.sha256(CONTENT).hexdigest(),
        "metadata": {"caption": "привет", "tags": ["a"]} if metadata is None else metadata,
        "file_id": file_id or str(uuid.uuid4()),
        "stored_name": name,
        "extension": "jpg",
        "temp_path": f"temp/{operation_id}/{name}",
    }
    wrapper.operations[operation_id] = {
        "id": operation_id,
        "type": "upload",
        "state": "processing",
        "version": 3,
        "params": params,
        "client_id": CLIENT_ID,
        "client_name": CLIENT_NAME,
        "deadline": "2026-12-14T10:10:00+00:00",
        "state_changed_at": "2026-12-14T10:00:05+00:00",
    }
    wrapper.steps[operation_id] = [
        {
            "id": str(uuid.uuid4()),
            "number": 1,
            "data": {
                "type": "transfer_result",
                "action": "upload",
                "result": "completed",
                "reason": None,
            },
        }
    ]
    wrapper.files[params["temp_path"]] = CONTENT
    return operation_id


def run(runner: JobRunner, operation_id: str, state: str = "processing") -> Outcome:
    return runner.run(uuid.UUID(operation_id), state, threading.Event())


def snapshot(wrapper: FakeWrapper, operation_id: str) -> dict:
    """Все, что задание меняет в базе знаний и хранилище, без случайных id шагов."""
    return {
        "state": wrapper.operations[operation_id]["state"],
        "steps": [step["data"] for step in wrapper.steps[operation_id]],
        "files": dict(wrapper.files),
        "index": dict(wrapper.index),
        "history": dict(wrapper.history),
    }


@pytest.fixture
def wrapper() -> FakeWrapper:
    return FakeWrapper()


@pytest.fixture
def producer() -> RecordingProducer:
    return RecordingProducer()


@pytest.fixture
def runner(wrapper: FakeWrapper, producer: RecordingProducer) -> JobRunner:
    return build_runner(wrapper, producer)
