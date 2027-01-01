import asyncio
import uuid
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError
from sqlalchemy import NullPool, create_engine, insert
from sqlalchemy.exc import IntegrityError

from notifier.database.dto import NotificationDTO, NotificationState
from notifier.database.errors import NotificationNotFoundError
from notifier.database.mappers import NotificationMapper
from notifier.database.models import NotificationModel
from notifier.database.postgres import PostgresNotifierDatabase


def test_create_and_get_notifications_of_both_types(clean_database: PostgresNotifierDatabase):
    subscriber_id = uuid.uuid4()
    cases = [
        (
            "file_change",
            {
                "subscription_id": str(uuid.uuid4()),
                "change_type": "added",
                "operation_id": str(uuid.uuid4()),
                "file_id": str(uuid.uuid4()),
                "client_id": str(uuid.uuid4()),
                "client_name": "Телеграм-сборщик",
                "metadata": {"system": {"source": ["telegram", "chat"]}, "custom": {}},
            },
            60,
        ),
        (
            "client_revoked",
            {
                "revoked_client_id": str(uuid.uuid4()),
                "revoked_client_name": "telegram-collector",
                "subscriptions": [
                    {"subscription_id": str(uuid.uuid4()), "matched_by": "client_id"},
                    {"subscription_id": str(uuid.uuid4()), "matched_by": "client_name"},
                ],
            },
            120,
        ),
    ]

    for notification_type, payload, retry_interval in cases:
        notification_id = uuid.uuid4()
        created = clean_database.create_notification(
            notification_id=notification_id,
            subscriber_id=subscriber_id,
            notification_type=notification_type,
            payload=payload,
            retry_interval_seconds=retry_interval,
        )
        fetched = clean_database.get_notification(notification_id)

        assert created == fetched
        assert fetched.id == notification_id
        assert fetched.subscriber_id == subscriber_id
        assert fetched.type == notification_type
        assert fetched.payload == payload
        assert fetched.state == NotificationState.PENDING
        assert fetched.retry_interval_seconds == retry_interval
        assert fetched.received_at.tzinfo is not None
        assert fetched.next_attempt_at.tzinfo is not None
        assert fetched.updated_at.tzinfo is not None


def test_list_notifications_returns_only_subscriber_entries_in_order(
    clean_database: PostgresNotifierDatabase,
):
    subscriber_a = uuid.uuid4()
    subscriber_b = uuid.uuid4()

    first_id = uuid.uuid4()
    second_id = uuid.uuid4()
    other_id = uuid.uuid4()

    clean_database.create_notification(
        notification_id=first_id,
        subscriber_id=subscriber_a,
        notification_type="file_change",
        payload={"seq": 1},
    )
    clean_database.create_notification(
        notification_id=other_id,
        subscriber_id=subscriber_b,
        notification_type="file_change",
        payload={"seq": 2},
    )
    clean_database.create_notification(
        notification_id=second_id,
        subscriber_id=subscriber_a,
        notification_type="client_revoked",
        payload={"seq": 3},
    )

    items = clean_database.list_notifications(subscriber_a)
    assert [item.id for item in items] == [first_id, second_id]


def test_get_unknown_notification_raises_not_found(clean_database: PostgresNotifierDatabase):
    missing_id = uuid.uuid4()
    with pytest.raises(NotificationNotFoundError) as exc_info:
        clean_database.get_notification(missing_id)
    assert exc_info.value.notification_id == missing_id


def test_duplicate_notification_id_is_rejected_by_primary_key(
    clean_database: PostgresNotifierDatabase,
):
    notification_id = uuid.uuid4()
    subscriber_id = uuid.uuid4()

    clean_database.create_notification(
        notification_id=notification_id,
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload={"file_id": str(uuid.uuid4())},
    )

    with pytest.raises(IntegrityError):
        clean_database.create_notification(
            notification_id=notification_id,
            subscriber_id=subscriber_id,
            notification_type="file_change",
            payload={"file_id": str(uuid.uuid4())},
        )


def test_database_can_be_called_both_synchronously_and_via_to_thread(
    clean_database: PostgresNotifierDatabase,
):
    subscriber_id = uuid.uuid4()
    notification_id = uuid.uuid4()

    # Синхронный вызов (как из задач Celery и консьюмера Kafka).
    created = clean_database.create_notification(
        notification_id=notification_id,
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload={"ok": True},
    )

    # Асинхронный вызов без блокировки цикла событий (как из обработчиков FastAPI/WebSocket).
    fetched = asyncio.run(asyncio.to_thread(clean_database.get_notification, notification_id))
    assert fetched == created


def test_notification_dto_rejects_invalid_values():
    now = datetime.now(UTC)
    base = {
        "id": uuid.uuid4(),
        "subscriber_id": uuid.uuid4(),
        "type": "file_change",
        "payload": {"k": "v"},
        "state": NotificationState.PENDING,
        "received_at": now,
        "next_attempt_at": now,
        "retry_interval_seconds": 60,
        "updated_at": now,
    }

    with pytest.raises(ValidationError):
        NotificationDTO(**(base | {"type": ""}))
    with pytest.raises(ValidationError):
        NotificationDTO(**(base | {"retry_interval_seconds": 0}))
    with pytest.raises(ValidationError):
        NotificationDTO(**(base | {"retry_interval_seconds": -10}))
    with pytest.raises(ValidationError):
        NotificationDTO(**(base | {"state": "unknown_state"}))


def test_database_check_constraints_reject_invalid_rows(database_url: str):
    engine = create_engine(database_url, poolclass=NullPool)
    base = {
        "subscriber_id": uuid.uuid4(),
        "type": "file_change",
        "payload": {"a": 1},
        "state": "pending",
        "retry_interval_seconds": 60,
    }
    invalid_rows = [
        # Пустой тип уведомления.
        base | {"id": uuid.uuid4(), "type": ""},
        # Содержимое не JSON-объект.
        base | {"id": uuid.uuid4(), "payload": ["not", "an", "object"]},
        # Недопустимое состояние.
        base | {"id": uuid.uuid4(), "state": "unknown"},
        # Нулевой и отрицательный интервал ретрая.
        base | {"id": uuid.uuid4(), "retry_interval_seconds": 0},
        base | {"id": uuid.uuid4(), "retry_interval_seconds": -5},
    ]

    try:
        for row in invalid_rows:
            with pytest.raises(IntegrityError):
                with engine.begin() as connection:
                    connection.execute(insert(NotificationModel).values(**row))
    finally:
        engine.dispose()


def test_mapper_converts_between_orm_model_and_dto():
    notification_id = uuid.uuid4()
    subscriber_id = uuid.uuid4()
    payload = {"file_id": str(uuid.uuid4()), "change_type": "deleted"}

    model = NotificationMapper.to_model(
        notification_id=notification_id,
        subscriber_id=subscriber_id,
        notification_type="file_change",
        payload=payload,
        retry_interval_seconds=60,
    )
    now = datetime.now(UTC)
    model.received_at = now
    model.next_attempt_at = now
    model.updated_at = now

    dto = NotificationMapper.to_dto(model)

    assert dto.id == notification_id
    assert dto.subscriber_id == subscriber_id
    assert dto.type == "file_change"
    assert dto.payload == payload
    assert dto.state == NotificationState.PENDING
    assert dto.received_at == now
    assert dto.next_attempt_at == now
    assert dto.retry_interval_seconds == 60
    assert dto.updated_at == now
