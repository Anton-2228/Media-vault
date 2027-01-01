from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

from sqlalchemy import create_engine, select
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session, sessionmaker

from notifier.database.dto import NotificationDTO
from notifier.database.errors import DatabaseUnavailableError, NotificationNotFoundError
from notifier.database.interface import (
    DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
    NotifierDatabase,
)
from notifier.database.mappers import NotificationMapper
from notifier.database.models import NotificationModel


class PostgresNotifierDatabase(NotifierDatabase):
    """Реализация модуля базы данных сервиса-нотифайера на PostgreSQL."""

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

    def create_notification(
        self,
        *,
        notification_id: UUID,
        subscriber_id: UUID,
        notification_type: str,
        payload: dict[str, Any],
        retry_interval_seconds: int = DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
    ) -> NotificationDTO:
        model = NotificationMapper.to_model(
            notification_id=notification_id,
            subscriber_id=subscriber_id,
            notification_type=notification_type,
            payload=payload,
            retry_interval_seconds=retry_interval_seconds,
        )
        with self._transaction() as session:
            session.add(model)
            session.flush()
            session.refresh(model)
        return NotificationMapper.to_dto(model)

    def get_notification(self, notification_id: UUID) -> NotificationDTO:
        with self._transaction() as session:
            model = session.get(NotificationModel, notification_id)
        if model is None:
            raise NotificationNotFoundError(notification_id)
        return NotificationMapper.to_dto(model)

    def list_notifications(self, subscriber_id: UUID) -> list[NotificationDTO]:
        stmt = (
            select(NotificationModel)
            .where(NotificationModel.subscriber_id == subscriber_id)
            .order_by(NotificationModel.received_at.asc(), NotificationModel.id.asc())
        )
        with self._transaction() as session:
            return [NotificationMapper.to_dto(model) for model in session.scalars(stmt).all()]
