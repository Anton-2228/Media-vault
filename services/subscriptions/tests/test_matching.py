import unicodedata
import uuid
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy import NullPool, create_engine, delete

from subscriptions.database.dto import ChangeType, SubscriptionFilters
from subscriptions.database.models import SubscriptionModel
from subscriptions.database.postgres import PostgresSubscriptionsDatabase
from subscriptions.matching import (
    ChangeEvent,
    EventMatcher,
    NotificationType,
    change_notification_id,
)


@pytest.fixture
def clean_database(database_url: str, database: PostgresSubscriptionsDatabase):
    """Очищает таблицу подписок перед тестом подбора, чтобы чужие тесты не мешали выборке."""
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as connection:
            connection.execute(delete(SubscriptionModel))
        yield database
    finally:
        with engine.begin() as connection:
            connection.execute(delete(SubscriptionModel))
        engine.dispose()


def make_event(
    *,
    change_type: str = "added",
    operation_id: uuid.UUID | None = None,
    file_id: uuid.UUID | None = None,
    client_id: uuid.UUID | None = None,
    client_name: str = "Телеграм-сборщик",
    source: list[str] | None = None,
    extension: str = "jpg",
    extra_fields: dict[str, Any] | None = None,
    custom: dict[str, Any] | None = None,
) -> ChangeEvent:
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
                "future_system_field": "kept",
            },
            "custom": custom if custom is not None else {str(resolved_client_id): {"tag": "v1"}},
        },
    }
    if extra_fields:
        payload |= extra_fields
    return ChangeEvent.model_validate(payload)


def test_matches_by_change_type(clean_database: PostgresSubscriptionsDatabase):
    matcher = EventMatcher(clean_database)
    subscriber_id = uuid.uuid4()
    by_type = {}
    for change_type in ChangeType:
        sub = clean_database.create_subscription(
            subscription_id=uuid.uuid4(),
            subscriber_id=subscriber_id,
            change_type=change_type,
            filters=SubscriptionFilters(),
        )
        by_type[change_type] = sub.id

    for change_type in ChangeType:
        notifications = matcher.match(make_event(change_type=change_type.value))
        assert [n.subscription_id for n in notifications] == [by_type[change_type]]
        assert notifications[0].type == NotificationType.FILE_CHANGE
        assert notifications[0].change_type == change_type


def test_client_name_subscription_matches_new_client_with_same_name_but_client_id_does_not(
    clean_database: PostgresSubscriptionsDatabase,
):
    matcher = EventMatcher(clean_database)
    old_actor_id = uuid.uuid4()
    new_actor_id = uuid.uuid4()
    shared_name = "telegram-collector"

    sub_by_id = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_id=old_actor_id),
    )
    sub_by_name = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_name=shared_name),
    )

    # Прежний клиент с прежним названием: срабатывают обе подписки.
    old_matches = matcher.match(make_event(client_id=old_actor_id, client_name=shared_name))
    assert {n.subscription_id for n in old_matches} == {sub_by_id.id, sub_by_name.id}

    # Новый клиент, занявший то же название после отзыва прежнего: срабатывает только по названию.
    new_matches = matcher.match(make_event(client_id=new_actor_id, client_name=shared_name))
    assert [n.subscription_id for n in new_matches] == [sub_by_name.id]

    # Прежний клиент под другим названием: срабатывает только по идентификатору.
    renamed_matches = matcher.match(make_event(client_id=old_actor_id, client_name="other-name"))
    assert [n.subscription_id for n in renamed_matches] == [sub_by_id.id]


def test_source_filter_includes_subsources_and_ignores_common_name_prefix(
    clean_database: PostgresSubscriptionsDatabase,
):
    matcher = EventMatcher(clean_database)
    subscriber_id = uuid.uuid4()

    sub_all = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(),
    )
    sub_root = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram"),
    )
    sub_chat = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram/chat"),
    )
    sub_deep = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram/chat/room1"),
    )
    sub_similar = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram/cha"),
    )

    # Точное совпадение и вложенный подисточник.
    assert {n.subscription_id for n in matcher.match(make_event(source=["telegram", "chat"]))} == {
        sub_all.id,
        sub_root.id,
        sub_chat.id,
    }
    assert {
        n.subscription_id
        for n in matcher.match(make_event(source=["telegram", "chat", "room1", "thread"]))
    } == {sub_all.id, sub_root.id, sub_chat.id, sub_deep.id}

    # Источник с общим началом имени («telegram/chats») не срабатывает на «telegram/chat».
    assert {n.subscription_id for n in matcher.match(make_event(source=["telegram", "chats"]))} == {
        sub_all.id,
        sub_root.id,
    }

    # Родительский источник не срабатывает на подписку на подисточник.
    assert {n.subscription_id for n in matcher.match(make_event(source=["telegram"]))} == {
        sub_all.id,
        sub_root.id,
    }
    assert sub_similar.id not in {
        n.subscription_id for n in matcher.match(make_event(source=["telegram", "chat"]))
    }


def test_source_and_extension_matching_normalizes_nfd_and_ignores_extension_case(
    clean_database: PostgresSubscriptionsDatabase,
):
    matcher = EventMatcher(clean_database)
    subscriber_id = uuid.uuid4()

    sub_nfc = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="café/ёлка", extension="JPG"),
    )
    sub_no_ext = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(extension=""),
    )
    sub_any_ext = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="café"),
    )

    # Событие с NFD-источником и расширением в нижнем регистре.
    nfd_source = [unicodedata.normalize("NFD", "café"), unicodedata.normalize("NFD", "ёлка")]
    matches = matcher.match(make_event(source=nfd_source, extension="jpg"))
    assert {n.subscription_id for n in matches} == {sub_nfc.id, sub_any_ext.id}

    # Файл без расширения срабатывает на extension="" и extension=None, но не на "JPG".
    no_ext_matches = matcher.match(make_event(source=["café", "ёлка"], extension=""))
    assert {n.subscription_id for n in no_ext_matches} == {sub_no_ext.id, sub_any_ext.id}


def test_same_event_gives_identical_deterministic_notification_ids(
    clean_database: PostgresSubscriptionsDatabase,
):
    matcher = EventMatcher(clean_database)
    sub_a = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.DELETED,
        filters=SubscriptionFilters(source="telegram"),
    )
    sub_b = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=sub_a.subscriber_id,
        change_type=ChangeType.DELETED,
        filters=SubscriptionFilters(extension="mp4"),
    )

    operation_id = uuid.uuid4()
    file_one = uuid.uuid4()
    file_two = uuid.uuid4()
    event_one = make_event(
        change_type="deleted",
        operation_id=operation_id,
        file_id=file_one,
        source=["telegram", "chat"],
        extension="mp4",
        extra_fields={"unknown_event_field": "ignored"},
    )
    event_two = make_event(
        change_type="deleted",
        operation_id=operation_id,
        file_id=file_two,
        source=["telegram", "chat"],
        extension="mp4",
    )

    first_run = matcher.match(event_one)
    second_run = matcher.match(event_one)
    assert first_run == second_run
    assert len(first_run) == 2

    by_sub = {n.subscription_id: n for n in first_run}
    assert by_sub[sub_a.id].notification_id == change_notification_id(
        operation_id=operation_id, file_id=file_one, subscription_id=sub_a.id
    )
    assert by_sub[sub_b.id].notification_id == change_notification_id(
        operation_id=operation_id, file_id=file_one, subscription_id=sub_b.id
    )
    assert by_sub[sub_a.id].notification_id != by_sub[sub_b.id].notification_id
    # Метаинформация события (включая custom и незнакомые поля system) передается целиком.
    assert by_sub[sub_a.id].metadata == event_one.metadata

    # Другой файл в той же операции удаления дает другие id уведомлений.
    other_file_run = matcher.match(event_two)
    assert {n.notification_id for n in first_run}.isdisjoint(
        {n.notification_id for n in other_file_run}
    )

    # Другая операция с тем же файлом тоже дает другие id уведомлений.
    other_op_run = matcher.match(
        make_event(
            change_type="deleted",
            operation_id=uuid.uuid4(),
            file_id=file_one,
            source=["telegram", "chat"],
            extension="mp4",
        )
    )
    assert {n.notification_id for n in first_run}.isdisjoint(
        {n.notification_id for n in other_op_run}
    )


def test_change_event_requires_valid_system_metadata():
    base = {
        "format_version": 1,
        "change_type": "added",
        "file_id": str(uuid.uuid4()),
        "operation_id": str(uuid.uuid4()),
        "client_id": str(uuid.uuid4()),
        "client_name": "collector",
    }
    for bad_metadata in (
        {},
        {"system": "not-a-dict"},
        {"system": {"source": [], "extension": "jpg"}},
        {"system": {"source": [""], "extension": "jpg"}},
        {"system": {"source": ["telegram"]}},
    ):
        with pytest.raises(ValidationError):
            ChangeEvent.model_validate(base | {"metadata": bad_metadata})


def test_combined_filters_require_every_condition_to_match(
    clean_database: PostgresSubscriptionsDatabase,
):
    matcher = EventMatcher(clean_database)
    actor_id = uuid.uuid4()
    sub = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=uuid.uuid4(),
        change_type=ChangeType.METADATA_CHANGED,
        filters=SubscriptionFilters(
            client_id=actor_id,
            source="youtube/channel",
            extension="mp4",
        ),
    )

    # Все условия выполнены.
    assert [
        n.subscription_id
        for n in matcher.match(
            make_event(
                change_type="metadata_changed",
                client_id=actor_id,
                source=["youtube", "channel", "2026"],
                extension="MP4",
            )
        )
    ] == [sub.id]

    # Несовпадение любого одного фильтра отсекает подписку.
    mismatches = [
        make_event(
            change_type="added",
            client_id=actor_id,
            source=["youtube", "channel", "2026"],
            extension="mp4",
        ),
        make_event(
            change_type="metadata_changed",
            client_id=uuid.uuid4(),
            source=["youtube", "channel", "2026"],
            extension="mp4",
        ),
        make_event(
            change_type="metadata_changed",
            client_id=actor_id,
            source=["youtube", "channels"],
            extension="mp4",
        ),
        make_event(
            change_type="metadata_changed",
            client_id=actor_id,
            source=["youtube", "channel", "2026"],
            extension="mkv",
        ),
    ]
    for event in mismatches:
        assert matcher.match(event) == []
