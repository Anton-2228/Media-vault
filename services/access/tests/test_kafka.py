"""Продьюсер против настоящего брокера кафки, который поднимается из теста."""

import json
import socket
import time
import uuid
from collections.abc import Iterator

import confluent_kafka
import pytest
from conftest import (
    TOKEN_KEY,
    RecordingProducer,
    build_client,
    result,
    result_consumer,
    upload_body,
    upload_in,
)
from fake_wrapper import FakeWrapper
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from access.kafka import KafkaProducer, KafkaSendError
from access.settings import Settings

KAFKA_IMAGE = "apache/kafka:4.3.1"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture(scope="session")
def kafka() -> Iterator[str]:
    """Один брокер в режиме KRaft. Внутри контейнера он слушает тот же порт, что и снаружи:
    адрес, который брокер сообщает клиентам, годится и для него самого."""
    port = free_port()
    container = (
        DockerContainer(KAFKA_IMAGE)
        .with_bind_ports(port, port)
        .with_envs(
            KAFKA_NODE_ID="1",
            KAFKA_PROCESS_ROLES="broker,controller",
            KAFKA_LISTENERS=f"PLAINTEXT://:{port},CONTROLLER://:9093",
            KAFKA_ADVERTISED_LISTENERS=f"PLAINTEXT://127.0.0.1:{port}",
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER",
            KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="1",
            KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS="0",
        )
        .waiting_for(LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(120))
    )
    with container:
        yield f"127.0.0.1:{port}"


def read_topic(bootstrap: str, topic: str, quiet: float = 3.0) -> list[confluent_kafka.Message]:
    """Все сообщения топика: читает с начала, пока `quiet` секунд не приходит новых."""
    consumer = confluent_kafka.Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": str(uuid.uuid4()),
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    messages = []
    last = time.monotonic()
    try:
        while time.monotonic() - last < quiet or not messages:
            message = consumer.poll(0.5)
            if message is not None and message.error() is None:
                messages.append(message)
                last = time.monotonic()
            assert time.monotonic() - last < 60, "topic is empty"
    finally:
        consumer.close()
    return messages


def test_completed_transfer_puts_exactly_one_job_into_the_topic(kafka: str):
    wrapper = FakeWrapper()
    topic = f"jobs-{uuid.uuid4()}"
    settings = Settings(token_key=TOKEN_KEY, jobs_topic=topic)
    producer = KafkaProducer(kafka, settings.kafka_max_message_bytes)
    with build_client(wrapper, settings, producer=producer) as client:
        body = upload_body(client)
        token = client.post("/uploads", json=body).json()["upload_token"]
        assert (
            client.put(
                "/ext-authz/transfers/upload",
                headers={"X-Transfer-Token": token, "Content-Length": "3"},
            ).status_code
            == 200
        )
        result = {"action": "upload", "result": "completed", "reason": None}
        # Второе сообщение — повтор той же передачи: задание не повторяется.
        for _ in range(2):
            path = f"/transfers/{body['operation_id']}/result"
            assert client.post(path, json=result).status_code == 204

    [job] = read_topic(kafka, topic)
    assert job.key() == body["operation_id"].encode()
    assert json.loads(job.value()) == {
        "format_version": 1,
        "operation_id": body["operation_id"],
        "state": "processing",
    }


def wait_until(condition, timeout: float = 60) -> None:
    started = time.monotonic()
    while not condition():
        assert time.monotonic() - started < timeout, "condition not reached"
        time.sleep(0.1)


def test_result_interrupted_before_the_offset_commit_is_delivered_again(kafka: str):
    wrapper = FakeWrapper()
    operation = upload_in(wrapper, "processed")
    events = RecordingProducer()
    group = str(uuid.uuid4())
    settings = Settings(
        token_key=TOKEN_KEY, results_topic=f"results-{uuid.uuid4()}", consumer_group=group
    )
    sender = KafkaProducer(kafka, settings.kafka_max_message_bytes)
    sender.send(settings.results_topic, uuid.UUID(operation["id"]), json.loads(result(operation)))
    sender.close()
    reads = f"/operations/{operation['id']}"

    # Кафка не принимает событие: тот же экземпляр возвращается к результату снова.
    events.down = True
    first = result_consumer(wrapper, events, settings, kafka)
    first.start()
    wait_until(lambda: wrapper.calls("GET", reads) >= 2)
    first.stop()
    assert operation["state"] == "processed"

    # Оффсет не подтвержден: результат получает и новый экземпляр той же группы.
    events.down = False
    second = result_consumer(wrapper, events, settings, kafka)
    second.start()
    wait_until(lambda: operation["state"] == "completed")
    second.stop()
    assert len([m for m in events.messages if m[0] == settings.events_topic]) == 1


def test_unreachable_kafka_is_a_send_error():
    producer = KafkaProducer(f"127.0.0.1:{free_port()}", 1024**2)
    try:
        started = time.monotonic()
        with pytest.raises(KafkaSendError):
            producer.send("jobs", uuid.uuid4(), {"format_version": 1})
        assert time.monotonic() - started < 10
    finally:
        producer.close()
