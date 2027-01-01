"""Тесты обработчика событий об изменениях и приема поручений об отзыве регистрации."""

import json
import logging
import uuid
from typing import Any

import pytest
from conftest import POSTGRES_IMAGE, RecordingProducer, make_settings, migrate
from fastapi.testclient import TestClient
from testcontainers.community.postgres import PostgresContainer

from subscriptions.database.dto import ChangeType, SubscriptionFilters
from subscriptions.database.postgres import PostgresSubscriptionsDatabase
from subscriptions.events import EventConsumer
from subscriptions.logs import JsonFormatter
from subscriptions.main import create_app
from subscriptions.matching import (
    EventMatcher,
    change_notification_id,
    revocation_notification_id,
)


def event_bytes(
    *,
    change_type: str = "added",
    operation_id: uuid.UUID | None = None,
    file_id: uuid.UUID | None = None,
    client_id: uuid.UUID | None = None,
    client_name: str = "Телеграм-сборщик",
    source: list[str] | None = None,
    extension: str = "jpg",
    extra: dict[str, Any] | None = None,
) -> bytes:
    resolved_file_id = file_id or uuid.uuid4()
    resolved_client_id = client_id or uuid.uuid4()
    payload: dict[str, Any] = {
        "format_version": 1,
        "change_type": change_type,
        "file_id": str(resolved_file_id),
        "operation_id": str(operation_id or uuid.uuid4()),
        "client_id": str(resolved_client_id),
        "client_name": client_name,
        "metadata": {
            "system": {
                "file_id": str(resolved_file_id),
                "name": f"photo.{extension}" if extension else "readme",
                "extension": extension,
                "source": source if source is not None else ["telegram", "chat"],
            },
            "custom": {str(resolved_client_id): {"note": "ok"}},
        },
    }
    if extra:
        payload |= extra
    return json.dumps(payload, ensure_ascii=False).encode()


def make_consumer(
    database: PostgresSubscriptionsDatabase, producer: RecordingProducer
) -> EventConsumer:
    return EventConsumer(
        EventMatcher(database),
        producer,
        bootstrap_servers="127.0.0.1:9092",
        group="test-group",
        events_topic="file-events",
        notifications_topic="notifications",
        max_message_bytes=16 * 1024**2,
        retry_pause=0.05,
    )


def test_event_handler_publishes_one_notification_per_subscription_and_repeat_gives_same_ids(
    clean_database: PostgresSubscriptionsDatabase,
):
    subscriber_a = uuid.uuid4()
    subscriber_b = uuid.uuid4()
    actor_id = uuid.uuid4()

    sub_a = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_a,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram"),
    )
    sub_b = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_b,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_id=actor_id, extension="jpg"),
    )
    # Неподходящая подписка уведомление не получает.
    clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.DELETED,
        filters=SubscriptionFilters(),
    )

    operation_id = uuid.uuid4()
    file_id = uuid.uuid4()
    raw = event_bytes(
        change_type="added",
        operation_id=operation_id,
        file_id=file_id,
        client_id=actor_id,
        extra={"unknown_future_field": {"nested": True}},
    )

    producer = RecordingProducer()
    consumer = make_consumer(clean_database, producer)

    assert consumer.handle(raw) is True
    assert len(producer.messages) == 2

    by_sub = {
        msg["payload"]["subscription_id"]: (topic, key, msg)
        for topic, key, msg in producer.messages
    }
    assert set(by_sub) == {str(sub_a.id), str(sub_b.id)}

    topic_a, key_a, msg_a = by_sub[str(sub_a.id)]
    assert topic_a == "notifications"
    assert key_a == subscriber_a
    assert msg_a["format_version"] == 1
    assert msg_a["type"] == "file_change"
    assert msg_a["subscriber_id"] == str(subscriber_a)
    assert msg_a["notification_id"] == str(
        change_notification_id(operation_id=operation_id, file_id=file_id, subscription_id=sub_a.id)
    )
    assert msg_a["payload"]["operation_id"] == str(operation_id)
    assert msg_a["payload"]["file_id"] == str(file_id)
    assert msg_a["payload"]["change_type"] == "added"
    assert msg_a["payload"]["client_id"] == str(actor_id)
    assert msg_a["payload"]["metadata"]["system"]["source"] == ["telegram", "chat"]

    # Повтор того же события дает уведомления с теми же id.
    first_messages = list(producer.messages)
    producer.messages.clear()
    assert consumer.handle(raw) is True
    assert producer.messages == first_messages


def test_unknown_event_type_is_committed_without_notifications(
    clean_database: PostgresSubscriptionsDatabase, caplog: pytest.LogCaptureFixture
):
    clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(),
    )
    producer = RecordingProducer()
    consumer = make_consumer(clean_database, producer)
    operation_id = uuid.uuid4()
    # Событие незнакомого типа даже с урезанной схемой будущей версии игнорируется и подтверждается.
    raw = json.dumps(
        {
            "format_version": 2,
            "change_type": "archived",
            "operation_id": str(operation_id),
        }
    ).encode()

    with caplog.at_level(logging.INFO):
        assert consumer.handle(raw) is True

    assert producer.messages == []
    entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
    assert any(
        e["level"] == "INFO"
        and e.get("change_type") == "archived"
        and e.get("operation_id") == str(operation_id)
        for e in entries
    )


def test_malformed_event_is_logged_and_committed(
    clean_database: PostgresSubscriptionsDatabase, caplog: pytest.LogCaptureFixture
):
    producer = RecordingProducer()
    consumer = make_consumer(clean_database, producer)

    with caplog.at_level(logging.ERROR):
        assert consumer.handle(b"not-json") is True
        assert consumer.handle(b"[1, 2, 3]") is True
        assert consumer.handle(json.dumps({"change_type": "added"}).encode()) is True

    assert producer.messages == []
    assert len(caplog.records) == 3


def test_kafka_send_failure_returns_false_so_offset_is_not_committed(
    clean_database: PostgresSubscriptionsDatabase, caplog: pytest.LogCaptureFixture
):
    clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(),
    )
    clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(),
    )
    producer = RecordingProducer()
    # Первое уведомление ушло, на втором кафка отказала: оффсет не подтверждается.
    producer.fail_after = 1
    consumer = make_consumer(clean_database, producer)
    operation_id = uuid.uuid4()
    actor_id = uuid.uuid4()

    with caplog.at_level(logging.ERROR):
        assert consumer.handle(event_bytes(operation_id=operation_id, client_id=actor_id)) is False

    entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
    assert any(
        e["level"] == "ERROR"
        and e.get("operation_id") == str(operation_id)
        and e.get("client_id") == str(actor_id)
        for e in entries
    )


def test_database_unavailable_during_event_returns_false(caplog: pytest.LogCaptureFixture):
    postgres = PostgresContainer(POSTGRES_IMAGE, driver="psycopg").start()
    database = PostgresSubscriptionsDatabase(postgres.get_connection_url(), connect_timeout=2)
    try:
        migrate(postgres.get_connection_url())
    finally:
        postgres.stop()

    producer = RecordingProducer()
    consumer = make_consumer(database, producer)
    operation_id = uuid.uuid4()
    actor_id = uuid.uuid4()
    try:
        with caplog.at_level(logging.ERROR):
            assert (
                consumer.handle(event_bytes(operation_id=operation_id, client_id=actor_id)) is False
            )
    finally:
        database.close()

    assert producer.messages == []
    entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
    assert any(
        e["level"] == "ERROR"
        and e.get("operation_id") == str(operation_id)
        and e.get("client_id") == str(actor_id)
        for e in entries
    )


def test_revocation_order_deletes_revoked_subs_notifies_watchers_and_repeat_is_idempotent(
    database_url: str, clean_database: PostgresSubscriptionsDatabase
):
    revoked_id = uuid.uuid4()
    revoked_name = "telegram-collector"
    watcher_a = uuid.uuid4()
    watcher_b = uuid.uuid4()
    unrelated_watcher = uuid.uuid4()

    # Собственные подписки отозванного (включая подписку на самого себя).
    clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=revoked_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_id=revoked_id),
    )
    clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=revoked_id,
        change_type=ChangeType.DELETED,
        filters=SubscriptionFilters(),
    )

    # У watcher_a две подписки на отозванного: одна по id, другая по имени.
    sub_a_by_id = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_a,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_id=revoked_id),
    )
    sub_a_by_name = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_a,
        change_type=ChangeType.METADATA_CHANGED,
        filters=SubscriptionFilters(client_name=revoked_name),
    )
    # У watcher_b одна подписка по имени.
    sub_b_by_name = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_b,
        change_type=ChangeType.REPLACED,
        filters=SubscriptionFilters(client_name=revoked_name),
    )
    # У unrelated_watcher подписка без фильтра по клиенту — уведомление ему не идет.
    sub_unrelated = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=unrelated_watcher,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram"),
    )

    producer = RecordingProducer()
    app = create_app(
        PostgresSubscriptionsDatabase(database_url),
        producer,
        make_settings(database_url),
    )
    order_body = {
        "order_id": str(uuid.uuid4()),
        "action": "revoke",
        "client_id": str(revoked_id),
        "client_name": revoked_name,
        "unknown_order_field": "ignored",
    }

    with TestClient(app) as test_client:
        first = test_client.post("/internal/auth-orders", json=order_body)
        assert first.status_code == 204

        # Подписки отозванного удалены, подписки подписчиков остались на месте.
        assert clean_database.list_subscriptions(revoked_id) == []
        assert {s.id for s in clean_database.list_subscriptions(watcher_a)} == {
            sub_a_by_id.id,
            sub_a_by_name.id,
        }
        assert [s.id for s in clean_database.list_subscriptions(watcher_b)] == [sub_b_by_name.id]
        assert [s.id for s in clean_database.list_subscriptions(unrelated_watcher)] == [
            sub_unrelated.id
        ]

        # По одному служебному уведомлению на каждого затронутого подписчика.
        assert len(producer.messages) == 2
        by_subscriber = {key: (topic, msg) for topic, key, msg in producer.messages}
        assert set(by_subscriber) == {watcher_a, watcher_b}

        topic_a, msg_a = by_subscriber[watcher_a]
        assert topic_a == "notifications"
        assert msg_a == {
            "format_version": 1,
            "notification_id": str(
                revocation_notification_id(revoked_client_id=revoked_id, subscriber_id=watcher_a)
            ),
            "subscriber_id": str(watcher_a),
            "type": "client_revoked",
            "payload": {
                "revoked_client_id": str(revoked_id),
                "revoked_client_name": revoked_name,
                "subscriptions": [
                    {"subscription_id": str(sub_a_by_id.id), "matched_by": "client_id"},
                    {"subscription_id": str(sub_a_by_name.id), "matched_by": "client_name"},
                ],
            },
        }

        topic_b, msg_b = by_subscriber[watcher_b]
        assert topic_b == "notifications"
        assert msg_b == {
            "format_version": 1,
            "notification_id": str(
                revocation_notification_id(revoked_client_id=revoked_id, subscriber_id=watcher_b)
            ),
            "subscriber_id": str(watcher_b),
            "type": "client_revoked",
            "payload": {
                "revoked_client_id": str(revoked_id),
                "revoked_client_name": revoked_name,
                "subscriptions": [
                    {"subscription_id": str(sub_b_by_name.id), "matched_by": "client_name"},
                ],
            },
        }

        # Повтор поручения об отзыве ничего не ломает и не создает новых id уведомлений.
        first_batch = list(producer.messages)
        producer.messages.clear()
        second = test_client.post("/internal/auth-orders", json=order_body)
        assert second.status_code == 204
        assert producer.messages == first_batch
        assert {s.id for s in clean_database.list_subscriptions(watcher_a)} == {
            sub_a_by_id.id,
            sub_a_by_name.id,
        }


def test_revocation_order_rejects_unknown_action_and_returns_503_on_kafka_error(
    database_url: str,
    clean_database: PostgresSubscriptionsDatabase,
    caplog: pytest.LogCaptureFixture,
):
    revoked_id = uuid.uuid4()
    watcher_id = uuid.uuid4()
    own_sub = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=revoked_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(),
    )
    clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_id=revoked_id),
    )

    producer = RecordingProducer()
    app = create_app(
        PostgresSubscriptionsDatabase(database_url),
        producer,
        make_settings(database_url),
    )
    with TestClient(app) as test_client:
        # Неподдерживаемое действие отклоняется валидацией 422, подписки не трогаются.
        rejected = test_client.post(
            "/internal/auth-orders",
            json={
                "order_id": str(uuid.uuid4()),
                "action": "block",
                "client_id": str(revoked_id),
                "client_name": "collector",
            },
        )
        assert rejected.status_code == 422
        assert producer.messages == []
        assert [s.id for s in clean_database.list_subscriptions(revoked_id)] == [own_sub.id]

        # Ошибка кафки при отправке уведомления об отзыве дает 503, чтобы auth повторил поручение.
        producer.down = True
        order_id = uuid.uuid4()
        with caplog.at_level(logging.ERROR):
            failed = test_client.post(
                "/internal/auth-orders",
                json={
                    "order_id": str(order_id),
                    "action": "revoke",
                    "client_id": str(revoked_id),
                    "client_name": "collector",
                },
            )
        assert failed.status_code == 503
        assert failed.json() == {"code": "kafka_unavailable"}

        entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
        assert any(
            e["level"] == "ERROR"
            and e.get("order_id") == str(order_id)
            and e.get("client_id") == str(revoked_id)
            for e in entries
        )
