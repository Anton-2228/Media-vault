from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID

from sqlalchemy import create_engine, select
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session, sessionmaker

from subscriptions.database.dto import ChangeType, SubscriptionDTO, SubscriptionFilters
from subscriptions.database.errors import DatabaseUnavailableError, SubscriptionNotFoundError
from subscriptions.database.interface import SubscriptionsDatabase
from subscriptions.database.mappers import SubscriptionMapper
from subscriptions.database.models import SubscriptionModel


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
