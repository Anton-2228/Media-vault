from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID

from sqlalchemy import create_engine, delete, func, or_, select, update
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session, sessionmaker

from subscriptions.database.dto import ChangeType, SubscriptionDTO, SubscriptionFilters
from subscriptions.database.errors import DatabaseUnavailableError, SubscriptionNotFoundError
from subscriptions.database.interface import SubscriptionsDatabase
from subscriptions.database.mappers import SubscriptionMapper
from subscriptions.database.models import SubscriptionModel
from subscriptions.naming import source_prefixes


class PostgresSubscriptionsDatabase(SubscriptionsDatabase):
    """Реализация модуля базы данных сервиса подписок на PostgreSQL."""

    def __init__(self, url: str, connect_timeout: int = 5) -> None:
        self._engine = create_engine(
            url,
            pool_pre_ping=True,
            # Параметры запросов не попадают в тексты ошибок, а значит и в логи.
            hide_parameters=True,
            connect_args={"connect_timeout": connect_timeout},
        )
        self._sessions = sessionmaker(self._engine, expire_on_commit=False)

    def close(self) -> None:
        self._engine.dispose()

    @contextmanager
    def _transaction(self) -> Iterator[Session]:
        try:
            with self._sessions.begin() as session:
                yield session
        except (OperationalError, InterfaceError, PoolTimeoutError) as error:
            raise DatabaseUnavailableError(str(error)) from error

    def create_subscription(
        self,
        *,
        subscription_id: UUID,
        subscriber_id: UUID,
        change_type: ChangeType,
        filters: SubscriptionFilters,
    ) -> SubscriptionDTO:
        model = SubscriptionMapper.to_model(
            subscription_id=subscription_id,
            subscriber_id=subscriber_id,
            change_type=change_type,
            filters=filters,
        )
        with self._transaction() as session:
            session.add(model)
            session.flush()
            session.refresh(model)
        return SubscriptionMapper.to_dto(model)

    def get_subscription(self, subscription_id: UUID, *, subscriber_id: UUID) -> SubscriptionDTO:
        stmt = select(SubscriptionModel).where(
            SubscriptionModel.id == subscription_id,
            SubscriptionModel.subscriber_id == subscriber_id,
        )
        with self._transaction() as session:
            model = session.scalars(stmt).one_or_none()
        if model is None:
            raise SubscriptionNotFoundError(subscription_id)
        return SubscriptionMapper.to_dto(model)

    def list_subscriptions(self, subscriber_id: UUID) -> list[SubscriptionDTO]:
        stmt = (
            select(SubscriptionModel)
            .where(SubscriptionModel.subscriber_id == subscriber_id)
            .order_by(SubscriptionModel.created_at.desc(), SubscriptionModel.id.asc())
        )
        with self._transaction() as session:
            return [SubscriptionMapper.to_dto(model) for model in session.scalars(stmt).all()]

    def update_subscription(
        self,
        *,
        subscription_id: UUID,
        subscriber_id: UUID,
        change_type: ChangeType,
        filters: SubscriptionFilters,
    ) -> SubscriptionDTO:
        m = SubscriptionModel
        stmt = (
            update(m)
            .where(m.id == subscription_id, m.subscriber_id == subscriber_id)
            .values(
                change_type=change_type.value,
                filter_client_id=filters.client_id,
                filter_client_name=filters.client_name,
                filter_source=filters.source,
                filter_extension=filters.extension,
                updated_at=func.now(),
            )
            .returning(m)
        )
        with self._transaction() as session:
            row = session.scalars(stmt).one_or_none()
        if row is None:
            raise SubscriptionNotFoundError(subscription_id)
        return SubscriptionMapper.to_dto(row)

    def delete_subscription(self, subscription_id: UUID, *, subscriber_id: UUID) -> None:
        m = SubscriptionModel
        stmt = (
            delete(m)
            .where(m.id == subscription_id, m.subscriber_id == subscriber_id)
            .returning(m.id)
        )
        with self._transaction() as session:
            deleted_id = session.scalars(stmt).one_or_none()
        if deleted_id is None:
            raise SubscriptionNotFoundError(subscription_id)

    def find_matching_subscriptions(
        self,
        *,
        change_type: ChangeType,
        client_id: UUID,
        client_name: str,
        source: str,
        extension: str,
    ) -> list[SubscriptionDTO]:
        m = SubscriptionModel
        prefixes = source_prefixes(source)
        # Подписка на «a/b» срабатывает на «a/b» и «a/b/c», но не на «a/bc».
        source_cond = (
            m.filter_source.is_(None)
            if not prefixes
            else or_(m.filter_source.is_(None), m.filter_source.in_(prefixes))
        )
        stmt = (
            select(m)
            .where(
                m.change_type == change_type.value,
                or_(m.filter_client_id.is_(None), m.filter_client_id == client_id),
                or_(m.filter_client_name.is_(None), m.filter_client_name == client_name),
                source_cond,
                or_(
                    m.filter_extension.is_(None),
                    func.lower(m.filter_extension) == func.lower(extension),
                ),
            )
            .order_by(m.created_at.asc(), m.id.asc())
        )
        with self._transaction() as session:
            return [SubscriptionMapper.to_dto(row) for row in session.scalars(stmt).all()]

    def delete_subscriber_subscriptions(self, subscriber_id: UUID) -> int:
        m = SubscriptionModel
        stmt = delete(m).where(m.subscriber_id == subscriber_id).returning(m.id)
        with self._transaction() as session:
            return len(session.scalars(stmt).all())

    def find_subscriptions_referencing_client(
        self, *, client_id: UUID, client_name: str
    ) -> list[SubscriptionDTO]:
        m = SubscriptionModel
        stmt = (
            select(m)
            .where(
                m.subscriber_id != client_id,
                or_(m.filter_client_id == client_id, m.filter_client_name == client_name),
            )
            .order_by(m.subscriber_id.asc(), m.created_at.asc(), m.id.asc())
        )
        with self._transaction() as session:
            return [SubscriptionMapper.to_dto(row) for row in session.scalars(stmt).all()]
