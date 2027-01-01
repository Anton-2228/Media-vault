"""Интеграционные тесты консьюмера Kafka и сигналов Redis pub/sub против настоящих брокеров."""

import json
import socket
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import confluent_kafka
import pytest
import redis
from conftest import RecordingSignalPublisher
from test_delivery import notification_bytes
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from notifier.consumer import NotificationConsumer
from notifier.database.postgres import PostgresNotifierDatabase
from notifier.delivery import NotificationDeliveryService, RetryPolicy
from notifier.signals import (
    CLOSE_CONNECTIONS_CHANNEL,
    NOTIFICATIONS_READY_CHANNEL,
    RedisSignalPublisher,
    SignalPublishError,
)

KAFKA_IMAGE = "apache/kafka:4.3.1"
REDIS_IMAGE = "redis:8.4-alpine"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture(scope="session")
def kafka() -> Iterator[str]:
    """Один брокер Kafka в режиме KRaft на свободном локальном порту."""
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


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    """Настоящий Redis для проверки публикации сигналов pub/sub."""
    container = (
        DockerContainer(REDIS_IMAGE)
        .with_exposed_ports(6379)
        .waiting_for(LogMessageWaitStrategy("Ready to accept connections").with_startup_timeout(30))
    )
    with container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/2"


def produce_raw(bootstrap: str, topic: str, key: uuid.UUID, raw: bytes) -> None:
    producer = confluent_kafka.Producer({"bootstrap.servers": bootstrap})
    delivered: list[Any] = []

    def on_delivery(err: Any, _msg: Any) -> None:
        delivered.append(err)

    producer.produce(topic, key=str(key).encode(), value=raw, on_delivery=on_delivery)
    producer.flush(10.0)
    assert delivered == [None]


def wait_until(condition: Callable[[], bool], timeout: float = 60.0) -> None:
    started = time.monotonic()
    while not condition():
        assert time.monotonic() - started < timeout, "condition not reached"
        time.sleep(0.1)


def read_pubsub_messages(
    pubsub: redis.client.PubSub, *, expected: int, timeout: float = 15.0
) -> list[tuple[str, str]]:
    received: list[tuple[str, str]] = []
    deadline = time.monotonic() + timeout
    while len(received) < expected and time.monotonic() < deadline:
        msg = pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
        if msg is not None and msg.get("type") == "message":
            received.append((str(msg["channel"]), str(msg["data"])))
    return received


def test_kafka_consumer_stores_deduplicates_and_publishes_redis_signal(
    kafka: str,
    redis_url: str,
    clean_database: PostgresNotifierDatabase,
):
    """Повтор сообщения из Kafka не создает второго уведомления; Redis получает сигнал."""
    subscriber_id = uuid.uuid4()
    change_id = uuid.uuid4()
    revoked_id = uuid.uuid4()
    topic = f"notifications-{uuid.uuid4()}"
    group = f"notifier-{uuid.uuid4()}"

    sub_client = redis.Redis.from_url(redis_url, decode_responses=True)
    pubsub = sub_client.pubsub()
    pubsub.subscribe(NOTIFICATIONS_READY_CHANNEL)
    # Ждем подтверждения подписки от Redis до запуска консьюмера.
    wait_until(lambda: pubsub.get_message(timeout=0.2) is not None, timeout=5.0)

    signals = RedisSignalPublisher(redis_url, timeout=2.0)
    delivery = NotificationDeliveryService(clean_database, RetryPolicy(60))
    consumer = NotificationConsumer(
        delivery,
        signals,
        bootstrap_servers=kafka,
        group=group,
        notifications_topic=topic,
        max_message_bytes=16 * 1024**2,
        retry_pause=0.2,
    )
    consumer.start()
    try:
        change_msg = notification_bytes(
            notification_id=change_id,
            subscriber_id=subscriber_id,
            notification_type="file_change",
        )
        revoked_msg = notification_bytes(
            notification_id=revoked_id,
            subscriber_id=subscriber_id,
            notification_type="client_revoked",
            payload={
                "revoked_client_id": str(uuid.uuid4()),
                "revoked_client_name": "revoked",
                "subscriptions": [],
            },
        )
        # Отправляем первое уведомление дважды (повтор) и следом служебное.
        produce_raw(kafka, topic, subscriber_id, change_msg)
        produce_raw(kafka, topic, subscriber_id, change_msg)
        produce_raw(kafka, topic, subscriber_id, revoked_msg)

        wait_until(lambda: len(clean_database.list_notifications(subscriber_id)) == 2)
        received = read_pubsub_messages(pubsub, expected=2)
    finally:
        consumer.stop()
        signals.close()
        pubsub.close()
        sub_client.close()

    stored = clean_database.list_notifications(subscriber_id)
    assert [item.id for item in stored] == [change_id, revoked_id]
    assert [item.type for item in stored] == ["file_change", "client_revoked"]
    assert received == [
        (NOTIFICATIONS_READY_CHANNEL, str(subscriber_id)),
        (NOTIFICATIONS_READY_CHANNEL, str(subscriber_id)),
    ]


def test_kafka_offset_is_committed_even_when_redis_is_unavailable(
    kafka: str,
    clean_database: PostgresNotifierDatabase,
):
    """При недоступном Redis уведомление сохранено и оффсет подтвержден в Kafka."""
    subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()
    second_id = uuid.uuid4()
    topic = f"notifications-{uuid.uuid4()}"
    group = f"notifier-{uuid.uuid4()}"

    # Первый консьюмер работает с недоступным Redis.
    unreachable_signals = RedisSignalPublisher(f"redis://127.0.0.1:{free_port()}/2", timeout=0.3)
    delivery = NotificationDeliveryService(clean_database, RetryPolicy(60))
    first = NotificationConsumer(
        delivery,
        unreachable_signals,
        bootstrap_servers=kafka,
        group=group,
        notifications_topic=topic,
        max_message_bytes=16 * 1024**2,
        retry_pause=0.2,
    )
    first.start()
    try:
        produce_raw(
            kafka,
            topic,
            subscriber_id,
            notification_bytes(notification_id=notification_id, subscriber_id=subscriber_id),
        )
        wait_until(lambda: len(clean_database.list_notifications(subscriber_id)) == 1)
        # Даем консьюмеру завершить коммит и неудавшуюся отправку сигнала в Redis.
        time.sleep(0.5)
    finally:
        first.stop()
        unreachable_signals.close()

    # Второй консьюмер той же группы получает только новое сообщение: первое уже подтверждено.
    recording = RecordingSignalPublisher()
    seen_ids: list[uuid.UUID] = []
    original_store = first._delivery.store_incoming  # для сигнатуры

    class SpyDelivery(NotificationDeliveryService):
        def store_incoming(self, notification: Any) -> Any:
            seen_ids.append(notification.notification_id)
            return super().store_incoming(notification)

    _ = original_store
    second = NotificationConsumer(
        SpyDelivery(clean_database, RetryPolicy(60)),
        recording,
        bootstrap_servers=kafka,
        group=group,
        notifications_topic=topic,
        max_message_bytes=16 * 1024**2,
        retry_pause=0.2,
    )
    second.start()
    try:
        produce_raw(
            kafka,
            topic,
            subscriber_id,
            notification_bytes(notification_id=second_id, subscriber_id=subscriber_id),
        )
        wait_until(lambda: len(clean_database.list_notifications(subscriber_id)) == 2)
    finally:
        second.stop()

    assert seen_ids == [second_id]
    assert recording.ready_signals == [subscriber_id]


def test_redis_signal_publisher_publishes_both_channels_and_raises_on_unreachable(redis_url: str):
    subscriber_id = uuid.uuid4()
    sub_client = redis.Redis.from_url(redis_url, decode_responses=True)
    pubsub = sub_client.pubsub()
    pubsub.subscribe(NOTIFICATIONS_READY_CHANNEL, CLOSE_CONNECTIONS_CHANNEL)
    wait_until(lambda: pubsub.get_message(timeout=0.2) is not None, timeout=5.0)
    # Считываем второе подтверждение подписки (для двух каналов).
    pubsub.get_message(timeout=0.5)

    publisher = RedisSignalPublisher(redis_url, timeout=2.0)
    try:
        publisher.publish_notifications_ready(subscriber_id)
        publisher.publish_close_connections(subscriber_id)
        received = read_pubsub_messages(pubsub, expected=2)
    finally:
        publisher.close()
        pubsub.close()
        sub_client.close()

    assert received == [
        (NOTIFICATIONS_READY_CHANNEL, str(subscriber_id)),
        (CLOSE_CONNECTIONS_CHANNEL, str(subscriber_id)),
    ]

    broken = RedisSignalPublisher(f"redis://127.0.0.1:{free_port()}/2", timeout=0.3)
    try:
        with pytest.raises(SignalPublishError):
            broken.publish_notifications_ready(subscriber_id)
    finally:
        broken.close()


def test_subscriptions_contract_sample_is_accepted_by_notifier_consumer(
    clean_database: PostgresNotifierDatabase,
):
    """Формат сообщения из `services/subscriptions/README.md` принимается без расхождений."""
    subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()
    signals = RecordingSignalPublisher()
    consumer = NotificationConsumer(
        NotificationDeliveryService(clean_database, RetryPolicy(60)),
        signals,
        bootstrap_servers="unused:9092",
        group="notifier-test",
        notifications_topic="notifications",
        max_message_bytes=16 * 1024**2,
    )
    sample = {
        "format_version": 1,
        "notification_id": str(notification_id),
        "subscriber_id": str(subscriber_id),
        "type": "file_change",
        "payload": {
            "subscription_id": str(uuid.uuid4()),
            "change_type": "added",
            "operation_id": str(uuid.uuid4()),
            "file_id": str(uuid.uuid4()),
            "client_id": str(uuid.uuid4()),
            "client_name": "Телеграм-сборщик",
            "metadata": {"system": {"source": ["telegram"], "extension": "jpg"}, "custom": {}},
        },
    }
    assert consumer.handle(json.dumps(sample).encode()) is True
    saved = clean_database.get_notification(notification_id)
    assert saved.payload == sample["payload"]
    assert signals.ready_signals == [subscriber_id]
