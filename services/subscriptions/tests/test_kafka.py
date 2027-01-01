"""Консьюмер событий и продьюсер уведомлений против настоящего брокера кафки."""

import json
import socket
import time
import uuid
from collections.abc import Callable, Iterator

import confluent_kafka
import pytest
from conftest import RecordingProducer
from test_events_and_revocation import event_bytes
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from subscriptions.database.dto import ChangeType, SubscriptionFilters
from subscriptions.database.postgres import PostgresSubscriptionsDatabase
from subscriptions.events import EventConsumer
from subscriptions.kafka import KafkaProducer, KafkaSendError
from subscriptions.matching import EventMatcher, change_notification_id

KAFKA_IMAGE = "apache/kafka:4.3.1"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture(scope="session")
def kafka() -> Iterator[str]:
    """Один брокер в режиме KRaft: слушает один и тот же порт внутри и снаружи контейнера."""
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


def read_topic(
    bootstrap: str, topic: str, *, expected_min: int = 1, quiet: float = 2.0
) -> list[confluent_kafka.Message]:
    """Читает сообщения топика с начала, пока `quiet` секунд не приходит новых."""
    consumer = confluent_kafka.Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": str(uuid.uuid4()),
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    messages: list[confluent_kafka.Message] = []
    started = time.monotonic()
    last = started
    try:
        while len(messages) < expected_min or time.monotonic() - last < quiet:
            message = consumer.poll(0.3)
            if message is not None and message.error() is None:
                messages.append(message)
                last = time.monotonic()
            assert time.monotonic() - started < 60, f"expected {expected_min}, got {len(messages)}"
    finally:
        consumer.close()
    return messages


def wait_until(condition: Callable[[], bool], timeout: float = 60.0) -> None:
    started = time.monotonic()
    while not condition():
        assert time.monotonic() - started < timeout, "condition not reached"
        time.sleep(0.1)


def test_event_consumer_publishes_notifications_repeats_keep_ids_and_unknown_type_is_committed(
    kafka: str, clean_database: PostgresSubscriptionsDatabase
):
    subscriber_id = uuid.uuid4()
    actor_id = uuid.uuid4()
    sub = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram", extension="jpg"),
    )

    events_topic = f"events-{uuid.uuid4()}"
    notifications_topic = f"notifications-{uuid.uuid4()}"
    group = f"group-{uuid.uuid4()}"

    sender = KafkaProducer(kafka, 16 * 1024**2)
    producer = KafkaProducer(kafka, 16 * 1024**2)
    consumer = EventConsumer(
        EventMatcher(clean_database),
        producer,
        bootstrap_servers=kafka,
        group=group,
        events_topic=events_topic,
        notifications_topic=notifications_topic,
        max_message_bytes=16 * 1024**2,
        retry_pause=0.2,
    )
    operation_id = uuid.uuid4()
    file_id = uuid.uuid4()
    valid_event = json.loads(
        event_bytes(
            change_type="added",
            operation_id=operation_id,
            file_id=file_id,
            client_id=actor_id,
        )
    )
    unknown_event = {
        "format_version": 2,
        "change_type": "archived",
        "operation_id": str(uuid.uuid4()),
    }

    consumer.start()
    try:
        # Отправляем событие незнакомого типа, затем валидное событие дважды (повтор).
        sender.send(events_topic, uuid.uuid4(), unknown_event)
        sender.send(events_topic, operation_id, valid_event)
        sender.send(events_topic, operation_id, valid_event)

        records = read_topic(kafka, notifications_topic, expected_min=2)
    finally:
        consumer.stop()
        producer.close()
        sender.close()

    assert len(records) == 2
    expected_id = str(
        change_notification_id(operation_id=operation_id, file_id=file_id, subscription_id=sub.id)
    )
    bodies = [json.loads(record.value()) for record in records]
    assert all(record.key() == str(subscriber_id).encode() for record in records)
    assert [body["notification_id"] for body in bodies] == [expected_id, expected_id]
    assert bodies[0] == bodies[1]
    assert bodies[0]["type"] == "file_change"
    assert bodies[0]["format_version"] == 1
    assert bodies[0]["payload"]["subscription_id"] == str(sub.id)


def test_failed_notification_publish_leaves_event_offset_uncommitted(
    kafka: str, clean_database: PostgresSubscriptionsDatabase
):
    subscriber_id = uuid.uuid4()
    sub = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(),
    )

    events_topic = f"events-{uuid.uuid4()}"
    notifications_topic = f"notifications-{uuid.uuid4()}"
    group = f"group-{uuid.uuid4()}"

    operation_id = uuid.uuid4()
    file_id = uuid.uuid4()
    sender = KafkaProducer(kafka, 16 * 1024**2)
    try:
        sender.send(
            events_topic,
            operation_id,
            json.loads(event_bytes(operation_id=operation_id, file_id=file_id)),
        )
    finally:
        sender.close()

    # Первый экземпляр не может записать уведомление в кафку: оффсет не подтверждается.
    failing_producer = RecordingProducer()
    failing_producer.down = True
    attempts = 0
    original_send = failing_producer.send

    def counting_send(topic: str, key: uuid.UUID, message: dict) -> None:
        nonlocal attempts
        attempts += 1
        original_send(topic, key, message)

    failing_producer.send = counting_send  # type: ignore[method-assign]

    first = EventConsumer(
        EventMatcher(clean_database),
        failing_producer,
        bootstrap_servers=kafka,
        group=group,
        events_topic=events_topic,
        notifications_topic=notifications_topic,
        max_message_bytes=16 * 1024**2,
        retry_pause=0.2,
    )
    first.start()
    try:
        wait_until(lambda: attempts >= 2)
    finally:
        first.stop()
    assert failing_producer.messages == []

    # Второй экземпляр той же группы получает то же неподтвержденное событие и отправляет его.
    working_producer = RecordingProducer()
    second = EventConsumer(
        EventMatcher(clean_database),
        working_producer,
        bootstrap_servers=kafka,
        group=group,
        events_topic=events_topic,
        notifications_topic=notifications_topic,
        max_message_bytes=16 * 1024**2,
        retry_pause=0.2,
    )
    second.start()
    try:
        wait_until(lambda: len(working_producer.messages) == 1)
    finally:
        second.stop()

    topic, key, body = working_producer.messages[0]
    assert topic == notifications_topic
    assert key == subscriber_id
    assert body["notification_id"] == str(
        change_notification_id(operation_id=operation_id, file_id=file_id, subscription_id=sub.id)
    )


def test_unreachable_kafka_is_a_send_error():
    producer = KafkaProducer(f"127.0.0.1:{free_port()}", 1024**2)
    try:
        started = time.monotonic()
        with pytest.raises(KafkaSendError):
            producer.send("notifications", uuid.uuid4(), {"format_version": 1})
        assert time.monotonic() - started < 10
    finally:
        producer.close()
