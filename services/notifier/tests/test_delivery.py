"""Тесты взятия уведомлений в отправку, подтверждений, сброса расписания и консьюмера."""

import json
import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from conftest import RecordingSignalPublisher
from sqlalchemy import NullPool, create_engine, update

from notifier.consumer import NotificationConsumer
from notifier.database.dto import NotificationState
from notifier.database.errors import DatabaseUnavailableError
from notifier.database.models import NotificationModel
from notifier.database.postgres import PostgresNotifierDatabase
from notifier.delivery import IncomingNotification, NotificationDeliveryService, RetryPolicy
from notifier.logs import JsonFormatter


def notification_bytes(
    *,
    notification_id: uuid.UUID | None = None,
    subscriber_id: uuid.UUID | None = None,
    notification_type: str = "file_change",
    payload: dict[str, Any] | None = None,
    format_version: int = 1,
    extra: dict[str, Any] | None = None,
) -> bytes:
    body: dict[str, Any] = {
        "format_version": format_version,
        "notification_id": str(notification_id or uuid.uuid4()),
        "subscriber_id": str(subscriber_id or uuid.uuid4()),
        "type": notification_type,
        "payload": payload
        if payload is not None
        else {
            "subscription_id": str(uuid.uuid4()),
            "change_type": "added",
            "operation_id": str(uuid.uuid4()),
            "file_id": str(uuid.uuid4()),
            "client_id": str(uuid.uuid4()),
            "client_name": "telegram-collector",
            "metadata": {"system": {"source": ["telegram"], "extension": "jpg"}, "custom": {}},
        },
    }
    if extra:
        body |= extra
    return json.dumps(body).encode()


def make_consumer(
    database: PostgresNotifierDatabase,
    signals: RecordingSignalPublisher,
    *,
    initial_interval: int = 60,
) -> NotificationConsumer:
    delivery = NotificationDeliveryService(database, RetryPolicy(initial_interval))
    return NotificationConsumer(
        delivery,
        signals,
        bootstrap_servers="unused:9092",
        group="notifier-test",
        notifications_topic="notifications",
        max_message_bytes=16 * 1024**2,
    )


def test_retry_policy_exponential_backoff_one_two_four_minutes(
    clean_database: PostgresNotifierDatabase,
):
    """Без подтверждения уведомление берется повторно через 1, 2 и 4 минуты."""
    subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()
    delivery = NotificationDeliveryService(clean_database, RetryPolicy(60))

    stored = delivery.store_incoming(
        IncomingNotification(
            format_version=1,
            notification_id=notification_id,
            subscriber_id=subscriber_id,
            type="file_change",
            payload={"change_type": "added"},
        )
    )
    assert stored is not None
    t0 = stored.received_at

    # Первая отправка в момент t1 >= t0 -> следующий повтор через 1 минуту (60 с).
    t1 = t0 + timedelta(seconds=5)
    first = delivery.claim_due(subscriber_id, now=t1)
    assert [item.id for item in first] == [notification_id]
    assert first[0].next_attempt_at == t1 + timedelta(minutes=1)
    assert first[0].retry_interval_seconds == 120

    # За секунду до истечения минуты уведомление не берется.
    assert delivery.claim_due(subscriber_id, now=t1 + timedelta(seconds=59)) == []

    # Через 1 минуту -> берется повторно, следующий повтор через 2 минуты (120 с).
    t2 = t1 + timedelta(minutes=1)
    second = delivery.claim_due(subscriber_id, now=t2)
    assert [item.id for item in second] == [notification_id]
    assert second[0].next_attempt_at == t2 + timedelta(minutes=2)
    assert second[0].retry_interval_seconds == 240

    assert delivery.claim_due(subscriber_id, now=t2 + timedelta(seconds=119)) == []

    # Через 2 минуты -> берется повторно, следующий повтор через 4 минуты (240 с).
    t3 = t2 + timedelta(minutes=2)
    third = delivery.claim_due(subscriber_id, now=t3)
    assert [item.id for item in third] == [notification_id]
    assert third[0].next_attempt_at == t3 + timedelta(minutes=4)
    assert third[0].retry_interval_seconds == 480

    assert delivery.claim_due(subscriber_id, now=t3 + timedelta(seconds=239)) == []

    # Через 4 минуты -> берется повторно, следующий повтор через 8 минут (480 с).
    t4 = t3 + timedelta(minutes=4)
    fourth = delivery.claim_due(subscriber_id, now=t4)
    assert [item.id for item in fourth] == [notification_id]
    assert fourth[0].next_attempt_at == t4 + timedelta(minutes=8)
    assert fourth[0].retry_interval_seconds == 960


def test_interval_does_not_grow_while_nobody_claims(clean_database: PostgresNotifierDatabase):
    """Пока уведомление никто не берет в отправку, время следующей попытки и интервал не растут."""
    subscriber_id = uuid.uuid4()
    other_subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()
    delivery = NotificationDeliveryService(clean_database, RetryPolicy(60))

    created = clean_database.insert_notification_if_absent(
        notification_id=notification_id,
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload={"seq": 1},
    )
    assert created is not None

    # Активность другого получателя не затрагивает уведомление неподключенного клиента.
    assert (
        delivery.claim_due(other_subscriber_id, now=created.received_at + timedelta(hours=3)) == []
    )

    untouched = clean_database.get_notification(notification_id)
    assert untouched.retry_interval_seconds == 60
    assert untouched.next_attempt_at == created.next_attempt_at

    # Когда получатель наконец подключается спустя часы, первый повтор все равно через 1 минуту.
    later = created.received_at + timedelta(hours=5)
    claimed = delivery.claim_due(subscriber_id, now=later)
    assert [item.id for item in claimed] == [notification_id]
    assert claimed[0].next_attempt_at == later + timedelta(minutes=1)
    assert claimed[0].retry_interval_seconds == 120


def test_two_concurrent_claims_return_notification_to_exactly_one(
    clean_database: PostgresNotifierDatabase,
):
    """Из двух одновременных взятий одного уведомления проходит ровно одно."""
    subscriber_id = uuid.uuid4()
    delivery = NotificationDeliveryService(clean_database, RetryPolicy(60))

    for idx in range(10):
        notification_id = uuid.uuid4()
        created = clean_database.insert_notification_if_absent(
            notification_id=notification_id,
            subscriber_id=subscriber_id,
            notification_type="file_change",
            payload={"iteration": idx},
        )
        assert created is not None
        claim_time = created.received_at + timedelta(seconds=1)
        barrier = threading.Barrier(2)

        def claim_once(at: datetime = claim_time, sync: threading.Barrier = barrier) -> list[Any]:
            sync.wait()
            return delivery.claim_due(subscriber_id, now=at)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = list(pool.map(lambda _: claim_once(), range(2)))

        claimed_ids = [item.id for item in first] + [item.id for item in second]
        assert claimed_ids == [notification_id]
        # Помечаем доставленным, чтобы следующая итерация гонялась за новым уведомлением.
        assert delivery.acknowledge(notification_id, subscriber_id=subscriber_id) is not None


def test_concurrent_claims_with_limit_split_multiple_notifications_without_duplicates(
    clean_database: PostgresNotifierDatabase,
):
    """С `limit=1` два параллельных взятия разбирают два уведомления без дублирования."""
    subscriber_id = uuid.uuid4()
    ids = {uuid.uuid4(), uuid.uuid4()}
    latest = datetime.now(UTC)
    for nid in ids:
        row = clean_database.insert_notification_if_absent(
            notification_id=nid,
            subscriber_id=subscriber_id,
            notification_type="file_change",
            payload={"id": str(nid)},
        )
        assert row is not None
        latest = max(latest, row.received_at)

    claim_time = latest + timedelta(seconds=1)
    barrier = threading.Barrier(2)

    def worker(_: int) -> list[uuid.UUID]:
        barrier.wait()
        return [
            item.id
            for item in clean_database.claim_due_notifications(
                subscriber_id, limit=1, now=claim_time
            )
        ]

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = list(pool.map(worker, range(2)))

    assert len(first) == 1
    assert len(second) == 1
    assert set(first + second) == ids


def test_acknowledge_marks_pending_delivered_and_ignores_final_states_and_other_subscribers(
    database_url: str, clean_database: PostgresNotifierDatabase
):
    """Подтверждение переводит только `pending` своего получателя; конечные состояния не трогает."""
    subscriber_id = uuid.uuid4()
    other_subscriber_id = uuid.uuid4()
    delivery = NotificationDeliveryService(clean_database, RetryPolicy(60))

    pending = clean_database.insert_notification_if_absent(
        notification_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload={"case": "pending"},
    )
    cancelled = clean_database.insert_notification_if_absent(
        notification_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        notification_type="client_revoked",
        payload={"case": "cancelled"},
    )
    undelivered = clean_database.insert_notification_if_absent(
        notification_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload={"case": "undelivered"},
    )
    assert pending and cancelled and undelivered

    # Переводим две записи в конечные состояния напрямую в БД (как в 6.2д).
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as conn:
            conn.execute(
                update(NotificationModel)
                .where(NotificationModel.id == cancelled.id)
                .values(state=NotificationState.CANCELLED)
            )
            conn.execute(
                update(NotificationModel)
                .where(NotificationModel.id == undelivered.id)
                .values(state=NotificationState.UNDELIVERED)
            )
    finally:
        engine.dispose()

    cancelled_before = clean_database.get_notification(cancelled.id)
    undelivered_before = clean_database.get_notification(undelivered.id)

    # Чужой получатель не может подтвердить уведомление.
    assert delivery.acknowledge(pending.id, subscriber_id=other_subscriber_id) is None
    assert clean_database.get_notification(pending.id).state == NotificationState.PENDING

    # Подтверждение несуществующего id возвращает None.
    assert delivery.acknowledge(uuid.uuid4(), subscriber_id=subscriber_id) is None

    # Подтверждение ожидающего уведомления переводит его в delivered.
    ack_time = pending.received_at + timedelta(seconds=10)
    delivered = delivery.acknowledge(pending.id, subscriber_id=subscriber_id, now=ack_time)
    assert delivered is not None
    assert delivered.state == NotificationState.DELIVERED
    assert delivered.updated_at == ack_time

    # Повторное подтверждение уже доставленного, отмененного или недоставленного ничего не меняет.
    later = ack_time + timedelta(minutes=5)
    assert delivery.acknowledge(pending.id, subscriber_id=subscriber_id, now=later) is None
    assert delivery.acknowledge(cancelled.id, subscriber_id=subscriber_id, now=later) is None
    assert delivery.acknowledge(undelivered.id, subscriber_id=subscriber_id, now=later) is None

    assert clean_database.get_notification(pending.id) == delivered
    assert clean_database.get_notification(cancelled.id) == cancelled_before
    assert clean_database.get_notification(undelivered.id) == undelivered_before

    # Доставленное больше никогда не берется в отправку.
    assert delivery.claim_due(subscriber_id, now=later + timedelta(days=1)) == []


def test_reset_retry_schedule_resets_only_pending_and_preserves_received_at(
    database_url: str, clean_database: PostgresNotifierDatabase
):
    """Сброс расписания возвращает интервал и ставит попытку на сейчас без смены received_at."""
    subscriber_id = uuid.uuid4()
    other_subscriber_id = uuid.uuid4()
    delivery = NotificationDeliveryService(clean_database, RetryPolicy(60))

    pending = clean_database.insert_notification_if_absent(
        notification_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload={"seq": 1},
    )
    delivered = clean_database.insert_notification_if_absent(
        notification_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload={"seq": 2},
    )
    other = clean_database.insert_notification_if_absent(
        notification_id=uuid.uuid4(),
        subscriber_id=other_subscriber_id,
        notification_type="file_change",
        payload={"seq": 3},
    )
    assert pending and delivered and other

    # Доставляем второе уведомление; первое и чужое прогоняем через несколько ретраев.
    assert delivery.acknowledge(delivered.id, subscriber_id=subscriber_id) is not None
    delivered_before = clean_database.get_notification(delivered.id)

    t1 = pending.received_at + timedelta(seconds=1)
    assert len(delivery.claim_due(subscriber_id, now=t1)) == 1
    t2 = t1 + timedelta(minutes=1)
    assert len(delivery.claim_due(subscriber_id, now=t2)) == 1
    # Сейчас у pending интервал вырос до 240 с и следующая попытка через 2 минуты.
    before_reset = clean_database.get_notification(pending.id)
    assert before_reset.retry_interval_seconds == 240
    assert before_reset.next_attempt_at == t2 + timedelta(minutes=2)

    assert len(delivery.claim_due(other_subscriber_id, now=t1)) == 1
    other_before = clean_database.get_notification(other.id)

    # Клиент переподключается сразу (до наступления next_attempt_at) -> сброс одним запросом.
    reconnect_at = t2 + timedelta(seconds=10)
    assert delivery.claim_due(subscriber_id, now=reconnect_at) == []
    reset_count = delivery.reset_schedule(subscriber_id, now=reconnect_at)
    assert reset_count == 1

    after_reset = clean_database.get_notification(pending.id)
    assert after_reset.received_at == pending.received_at
    assert after_reset.next_attempt_at == reconnect_at
    assert after_reset.retry_interval_seconds == 60
    assert after_reset.updated_at == reconnect_at

    # Доставленное уведомление и уведомления других клиентов не изменены.
    assert clean_database.get_notification(delivered.id) == delivered_before
    assert clean_database.get_notification(other.id) == other_before

    # После сброса уведомление берется сразу, и следующий ретрай снова через 1 минуту.
    reclaimed = delivery.claim_due(subscriber_id, now=reconnect_at)
    assert [item.id for item in reclaimed] == [pending.id]
    assert reclaimed[0].next_attempt_at == reconnect_at + timedelta(minutes=1)
    assert reclaimed[0].retry_interval_seconds == 120


def test_consumer_handles_change_service_and_future_types_and_ignores_extra_fields(
    clean_database: PostgresNotifierDatabase,
):
    """Консьюмер одинаково обрабатывает уведомления об изменениях, служебные и будущие типы."""
    subscriber_id = uuid.uuid4()
    signals = RecordingSignalPublisher()
    consumer = make_consumer(clean_database, signals)

    change_id = uuid.uuid4()
    revoked_id = uuid.uuid4()
    future_id = uuid.uuid4()

    messages = [
        notification_bytes(
            notification_id=change_id,
            subscriber_id=subscriber_id,
            notification_type="file_change",
            extra={"future_envelope_field": "ignored"},
        ),
        notification_bytes(
            notification_id=revoked_id,
            subscriber_id=subscriber_id,
            notification_type="client_revoked",
            payload={
                "revoked_client_id": str(uuid.uuid4()),
                "revoked_client_name": "old-client",
                "subscriptions": [
                    {"subscription_id": str(uuid.uuid4()), "matched_by": "client_id"}
                ],
            },
        ),
        notification_bytes(
            notification_id=future_id,
            subscriber_id=subscriber_id,
            notification_type="quota_warning",
            format_version=2,
            payload={"limit": 100},
        ),
    ]

    for raw in messages:
        assert consumer.handle(raw) is True

    stored = clean_database.list_notifications(subscriber_id)
    assert [item.id for item in stored] == [change_id, revoked_id, future_id]
    assert [item.type for item in stored] == ["file_change", "client_revoked", "quota_warning"]
    assert signals.ready_signals == [subscriber_id, subscriber_id, subscriber_id]


def test_consumer_duplicate_message_does_not_create_second_row(
    clean_database: PostgresNotifierDatabase,
):
    """Повтор сообщения с тем же id не создает второго уведомления."""
    subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()
    signals = RecordingSignalPublisher()
    consumer = make_consumer(clean_database, signals)

    raw = notification_bytes(notification_id=notification_id, subscriber_id=subscriber_id)
    assert consumer.handle(raw) is True
    assert consumer.handle(raw) is True

    stored = clean_database.list_notifications(subscriber_id)
    assert [item.id for item in stored] == [notification_id]
    assert signals.ready_signals == [subscriber_id]


def test_consumer_keeps_saved_notification_and_commits_when_redis_is_unavailable(
    clean_database: PostgresNotifierDatabase,
    caplog: pytest.LogCaptureFixture,
):
    """При недоступном Redis уведомление сохраняется, а консьюмер возвращает True (коммитит)."""
    subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()
    signals = RecordingSignalPublisher()
    signals.down = True
    consumer = make_consumer(clean_database, signals)

    with caplog.at_level(logging.WARNING):
        assert (
            consumer.handle(
                notification_bytes(notification_id=notification_id, subscriber_id=subscriber_id)
            )
            is True
        )

    assert clean_database.get_notification(notification_id).subscriber_id == subscriber_id
    entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
    assert any(
        entry["level"] == "WARNING"
        and entry.get("client_id") == str(subscriber_id)
        and entry.get("notification_id") == str(notification_id)
        for entry in entries
    )


def test_consumer_returns_false_when_database_is_unavailable(
    clean_database: PostgresNotifierDatabase,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
):
    """При недоступном PostgreSQL оффсет не подтверждается (False) и пишется ERROR."""
    subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()
    operation_id = uuid.uuid4()
    signals = RecordingSignalPublisher()
    consumer = make_consumer(clean_database, signals)

    def fail_insert(**_kwargs: Any) -> None:
        raise DatabaseUnavailableError("db down")

    monkeypatch.setattr(clean_database, "insert_notification_if_absent", fail_insert)

    raw = notification_bytes(
        notification_id=notification_id,
        subscriber_id=subscriber_id,
        payload={"operation_id": str(operation_id)},
    )
    with caplog.at_level(logging.ERROR):
        assert consumer.handle(raw) is False

    assert signals.ready_signals == []
    entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
    assert any(
        entry["level"] == "ERROR"
        and entry.get("client_id") == str(subscriber_id)
        and entry.get("operation_id") == str(operation_id)
        for entry in entries
    )


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        b"[]",
        b'{"format_version": 1}',
        json.dumps(
            {
                "format_version": 1,
                "notification_id": str(uuid.uuid4()),
                "subscriber_id": str(uuid.uuid4()),
                "type": "",
                "payload": {},
            }
        ).encode(),
        json.dumps(
            {
                "format_version": 1,
                "notification_id": str(uuid.uuid4()),
                "subscriber_id": str(uuid.uuid4()),
                "type": "file_change",
                "payload": ["not-an-object"],
            }
        ).encode(),
    ],
)
def test_consumer_commits_and_logs_error_for_malformed_messages(
    raw: bytes,
    clean_database: PostgresNotifierDatabase,
    caplog: pytest.LogCaptureFixture,
):
    signals = RecordingSignalPublisher()
    consumer = make_consumer(clean_database, signals)

    with caplog.at_level(logging.ERROR):
        assert consumer.handle(raw) is True

    assert signals.ready_signals == []
    assert any(record.levelno == logging.ERROR for record in caplog.records)


def test_retry_policy_validates_bounds():
    with pytest.raises(ValueError):
        RetryPolicy(initial_interval_seconds=0)
    with pytest.raises(ValueError):
        RetryPolicy(backoff_factor=0)
    policy = RetryPolicy(initial_interval_seconds=60, backoff_factor=2)
    assert policy.initial_interval_seconds == 60
    assert policy.backoff_factor == 2
