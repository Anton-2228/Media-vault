import uuid
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError
from sqlalchemy import NullPool, create_engine, insert
from sqlalchemy.exc import IntegrityError

from subscriptions.database.dto import ChangeType, SubscriptionFilters
from subscriptions.database.errors import SubscriptionNotFoundError
from subscriptions.database.mappers import SubscriptionMapper
from subscriptions.database.models import SubscriptionModel
from subscriptions.database.postgres import PostgresSubscriptionsDatabase


def test_create_and_get_subscription_with_filter_variants(database: PostgresSubscriptionsDatabase):
    subscriber_id = uuid.uuid4()
    actor_id = uuid.uuid4()

    cases = [
        (ChangeType.ADDED, SubscriptionFilters()),
        (
            ChangeType.REPLACED,
            SubscriptionFilters(client_id=actor_id, source="telegram/chat", extension="mp4"),
        ),
        (
            ChangeType.METADATA_CHANGED,
            SubscriptionFilters(client_name="phone-sync", source="phone", extension=""),
        ),
        (ChangeType.DELETED, SubscriptionFilters(extension="jpg")),
    ]

    for change_type, filters in cases:
        subscription_id = uuid.uuid4()
        created = database.create_subscription(
            subscription_id=subscription_id,
            subscriber_id=subscriber_id,
            change_type=change_type,
            filters=filters,
        )
        fetched = database.get_subscription(subscription_id, subscriber_id=subscriber_id)

        assert created == fetched
        assert fetched.id == subscription_id
        assert fetched.subscriber_id == subscriber_id
        assert fetched.change_type == change_type
        assert fetched.filters == filters
        assert fetched.created_at.tzinfo is not None
        assert fetched.updated_at.tzinfo is not None


def test_list_subscriptions_returns_only_own_entries_newest_first(
    database: PostgresSubscriptionsDatabase,
):
    owner_id = uuid.uuid4()
    other_id = uuid.uuid4()

    first_id = uuid.uuid4()
    second_id = uuid.uuid4()
    foreign_id = uuid.uuid4()

    database.create_subscription(
        subscription_id=first_id,
        subscriber_id=owner_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="youtube"),
    )
    database.create_subscription(
        subscription_id=foreign_id,
        subscriber_id=other_id,
        change_type=ChangeType.DELETED,
        filters=SubscriptionFilters(),
    )
    database.create_subscription(
        subscription_id=second_id,
        subscriber_id=owner_id,
        change_type=ChangeType.REPLACED,
        filters=SubscriptionFilters(extension="png"),
    )

    owner_items = database.list_subscriptions(owner_id)
    assert [item.id for item in owner_items] == [second_id, first_id]


def test_foreign_subscription_is_hidden_from_get(database: PostgresSubscriptionsDatabase):
    owner_id = uuid.uuid4()
    stranger_id = uuid.uuid4()
    subscription_id = uuid.uuid4()

    original = database.create_subscription(
        subscription_id=subscription_id,
        subscriber_id=owner_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram"),
    )

    with pytest.raises(SubscriptionNotFoundError):
        database.get_subscription(subscription_id, subscriber_id=stranger_id)

    assert database.get_subscription(subscription_id, subscriber_id=owner_id) == original


def test_filters_dto_rejects_invalid_combinations():
    with pytest.raises(ValidationError):
        SubscriptionFilters(client_id=uuid.uuid4(), client_name="both")
    with pytest.raises(ValidationError):
        SubscriptionFilters(client_name="")
    with pytest.raises(ValidationError):
        SubscriptionFilters(source="")


def test_database_check_constraints_reject_invalid_rows(database_url: str):
    engine = create_engine(database_url, poolclass=NullPool)
    invalid_rows = [
        # Заданы и client_id, и client_name одновременно.
        {
            "id": uuid.uuid4(),
            "subscriber_id": uuid.uuid4(),
            "change_type": "added",
            "filter_client_id": uuid.uuid4(),
            "filter_client_name": "collector",
            "filter_source": None,
            "filter_extension": None,
        },
        # Пустая строка в filter_client_name.
        {
            "id": uuid.uuid4(),
            "subscriber_id": uuid.uuid4(),
            "change_type": "added",
            "filter_client_id": None,
            "filter_client_name": "",
            "filter_source": None,
            "filter_extension": None,
        },
        # Пустая строка в filter_source.
        {
            "id": uuid.uuid4(),
            "subscriber_id": uuid.uuid4(),
            "change_type": "added",
            "filter_client_id": None,
            "filter_client_name": None,
            "filter_source": "",
            "filter_extension": None,
        },
    ]

    try:
        for row in invalid_rows:
            with pytest.raises(IntegrityError):
                with engine.begin() as connection:
                    connection.execute(insert(SubscriptionModel).values(**row))
    finally:
        engine.dispose()


def test_mapper_converts_between_orm_model_and_dto():
    subscription_id = uuid.uuid4()
    subscriber_id = uuid.uuid4()
    actor_id = uuid.uuid4()
    filters = SubscriptionFilters(client_id=actor_id, source="phone/camera", extension="heic")

    model = SubscriptionMapper.to_model(
        subscription_id=subscription_id,
        subscriber_id=subscriber_id,
        change_type=ChangeType.ADDED,
        filters=filters,
    )
    now = datetime.now(UTC)
    model.created_at = now
    model.updated_at = now

    dto = SubscriptionMapper.to_dto(model)

    assert dto.id == subscription_id
    assert dto.subscriber_id == subscriber_id
    assert dto.change_type == ChangeType.ADDED
    assert dto.filters == filters
    assert dto.created_at == now
    assert dto.updated_at == now


def test_update_and_delete_subscription_enforce_ownership(
    database: PostgresSubscriptionsDatabase,
):
    owner_id = uuid.uuid4()
    stranger_id = uuid.uuid4()
    subscription_id = uuid.uuid4()

    created = database.create_subscription(
        subscription_id=subscription_id,
        subscriber_id=owner_id,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram"),
    )

    with pytest.raises(SubscriptionNotFoundError):
        database.update_subscription(
            subscription_id=subscription_id,
            subscriber_id=stranger_id,
            change_type=ChangeType.DELETED,
            filters=SubscriptionFilters(),
        )

    with pytest.raises(SubscriptionNotFoundError):
        database.delete_subscription(subscription_id, subscriber_id=stranger_id)

    updated = database.update_subscription(
        subscription_id=subscription_id,
        subscriber_id=owner_id,
        change_type=ChangeType.REPLACED,
        filters=SubscriptionFilters(client_name="collector", extension="png"),
    )
    assert updated.id == created.id
    assert updated.change_type == ChangeType.REPLACED
    assert updated.filters == SubscriptionFilters(client_name="collector", extension="png")
    assert updated.created_at == created.created_at
    assert updated.updated_at >= created.updated_at

    database.delete_subscription(subscription_id, subscriber_id=owner_id)
    with pytest.raises(SubscriptionNotFoundError):
        database.get_subscription(subscription_id, subscriber_id=owner_id)
    with pytest.raises(SubscriptionNotFoundError):
        database.delete_subscription(subscription_id, subscriber_id=owner_id)


def test_delete_subscriber_subscriptions_and_find_referencing_client(
    clean_database: PostgresSubscriptionsDatabase,
):
    revoked_id = uuid.uuid4()
    revoked_name = "old-collector"
    watcher_a = uuid.uuid4()
    watcher_b = uuid.uuid4()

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
        filters=SubscriptionFilters(source="telegram"),
    )

    # Подписки других сервисов-пользователей: по id, по имени, без фильтра клиента и на чужого.
    by_id = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_a,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_id=revoked_id),
    )
    by_name = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_a,
        change_type=ChangeType.REPLACED,
        filters=SubscriptionFilters(client_name=revoked_name),
    )
    by_name_b = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_b,
        change_type=ChangeType.DELETED,
        filters=SubscriptionFilters(client_name=revoked_name),
    )
    wildcard = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_b,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(source="telegram"),
    )
    unrelated = clean_database.create_subscription(
        subscription_id=uuid.uuid4(),
        subscriber_id=watcher_b,
        change_type=ChangeType.ADDED,
        filters=SubscriptionFilters(client_name="someone-else"),
    )

    # Поиск подписок других клиентов исключает собственные подписки отозванного и лишние фильтры.
    referencing = clean_database.find_subscriptions_referencing_client(
        client_id=revoked_id, client_name=revoked_name
    )
    assert {item.id for item in referencing} == {by_id.id, by_name.id, by_name_b.id}

    # Удаление подписок отозванного идемпотентно и не трогает чужие.
    assert clean_database.delete_subscriber_subscriptions(revoked_id) == 2
    assert clean_database.delete_subscriber_subscriptions(revoked_id) == 0
    assert clean_database.list_subscriptions(revoked_id) == []
    assert {item.id for item in clean_database.list_subscriptions(watcher_a)} == {
        by_id.id,
        by_name.id,
    }
    assert {item.id for item in clean_database.list_subscriptions(watcher_b)} == {
        by_name_b.id,
        wildcard.id,
        unrelated.id,
    }
