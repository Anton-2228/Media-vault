from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import DateTime, create_engine, func, literal, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.sql import ColumnElement

from notifier.database.dto import NotificationDTO, NotificationState
from notifier.database.errors import DatabaseUnavailableError, NotificationNotFoundError
from notifier.database.interface import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_CLAIM_LIMIT,
    DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
    DEFAULT_RETRY_BACKOFF_FACTOR,
    NotifierDatabase,
)
from notifier.database.mappers import NotificationMapper
from notifier.database.models import NotificationModel


def _now_expr(now: datetime | None) -> ColumnElement[datetime]:
    """Часы PostgreSQL по умолчанию или заданный момент времени с часовым поясом."""
    if now is None:
        return func.now()
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return literal(now, type_=DateTime(timezone=True))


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

    def insert_notification_if_absent(
        self,
        *,
        notification_id: UUID,
        subscriber_id: UUID,
        notification_type: str,
        payload: dict[str, Any],
        retry_interval_seconds: int = DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
    ) -> NotificationDTO | None:
        stmt = (
            pg_insert(NotificationModel)
            .values(
                id=notification_id,
                subscriber_id=subscriber_id,
                type=notification_type,
                payload=payload,
                state=NotificationState.PENDING,
                retry_interval_seconds=retry_interval_seconds,
            )
            .on_conflict_do_nothing(index_elements=[NotificationModel.id])
            .returning(NotificationModel)
        )
        with self._transaction() as session:
            model = session.scalars(stmt).one_or_none()
        return NotificationMapper.to_dto(model) if model is not None else None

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

    def claim_due_notifications(
        self,
        subscriber_id: UUID,
        *,
        limit: int = DEFAULT_CLAIM_LIMIT,
        backoff_factor: int = DEFAULT_RETRY_BACKOFF_FACTOR,
        now: datetime | None = None,
    ) -> list[NotificationDTO]:
        if limit < 1 or backoff_factor < 1:
            raise ValueError("limit and backoff_factor must be at least 1")
        now_expr = _now_expr(now)
        # SKIP LOCKED гарантирует: при параллельных взятиях каждое уведомление достанется одному.
        due = (
            select(NotificationModel.id)
            .where(
                NotificationModel.subscriber_id == subscriber_id,
                NotificationModel.state == NotificationState.PENDING,
                NotificationModel.next_attempt_at <= now_expr,
            )
            .order_by(NotificationModel.received_at.asc(), NotificationModel.id.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
            .cte("due")
        )
        delay = func.make_interval(0, 0, 0, 0, 0, 0, NotificationModel.retry_interval_seconds)
        stmt = (
            update(NotificationModel)
            .where(
                NotificationModel.id == due.c.id,
                NotificationModel.state == NotificationState.PENDING,
                NotificationModel.next_attempt_at <= now_expr,
            )
            .values(
                next_attempt_at=now_expr + delay,
                retry_interval_seconds=NotificationModel.retry_interval_seconds * backoff_factor,
                attempts=NotificationModel.attempts + 1,
                updated_at=now_expr,
            )
            .returning(NotificationModel)
        )
        with self._transaction() as session:
            items = [NotificationMapper.to_dto(model) for model in session.scalars(stmt).all()]
        items.sort(key=lambda item: (item.received_at, item.id))
        return items

    def acknowledge_notification(
        self, notification_id: UUID, *, subscriber_id: UUID, now: datetime | None = None
    ) -> NotificationDTO | None:
        stmt = (
            update(NotificationModel)
            .where(
                NotificationModel.id == notification_id,
                NotificationModel.subscriber_id == subscriber_id,
                NotificationModel.state == NotificationState.PENDING,
            )
            .values(state=NotificationState.DELIVERED, updated_at=_now_expr(now))
            .returning(NotificationModel)
        )
        with self._transaction() as session:
            model = session.scalars(stmt).one_or_none()
        return NotificationMapper.to_dto(model) if model is not None else None

    def reset_retry_schedule(
        self,
        subscriber_id: UUID,
        *,
        initial_retry_interval_seconds: int = DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
        now: datetime | None = None,
    ) -> int:
        if initial_retry_interval_seconds < 1:
            raise ValueError("initial_retry_interval_seconds must be at least 1")
        now_expr = _now_expr(now)
        stmt = (
            update(NotificationModel)
            .where(
                NotificationModel.subscriber_id == subscriber_id,
                NotificationModel.state == NotificationState.PENDING,
            )
            .values(
                next_attempt_at=now_expr,
                retry_interval_seconds=initial_retry_interval_seconds,
                updated_at=now_expr,
            )
        )
        with self._transaction() as session:
            return int(session.execute(stmt).rowcount or 0)

    def list_due_subscribers(
        self,
        *,
        limit: int = DEFAULT_BATCH_SIZE,
        after_subscriber_id: UUID | None = None,
        now: datetime | None = None,
    ) -> list[UUID]:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        now_expr = _now_expr(now)
        stmt = (
            select(NotificationModel.subscriber_id)
            .distinct()
            .where(
                NotificationModel.state == NotificationState.PENDING,
                NotificationModel.next_attempt_at <= now_expr,
            )
            .order_by(NotificationModel.subscriber_id.asc())
            .limit(limit)
        )
        if after_subscriber_id is not None:
            stmt = stmt.where(NotificationModel.subscriber_id > after_subscriber_id)
        with self._transaction() as session:
            return list(session.scalars(stmt).all())

    def expire_old_notifications(
        self,
        *,
        max_delivery_seconds: int,
        limit: int = DEFAULT_BATCH_SIZE,
        now: datetime | None = None,
    ) -> list[NotificationDTO]:
        if max_delivery_seconds < 1 or limit < 1:
            raise ValueError("max_delivery_seconds and limit must be at least 1")
        now_expr = _now_expr(now)
        cutoff = now_expr - func.make_interval(0, 0, 0, 0, 0, 0, max_delivery_seconds)
        expired = (
            select(NotificationModel.id)
            .where(
                NotificationModel.state == NotificationState.PENDING,
                NotificationModel.received_at <= cutoff,
            )
            .order_by(NotificationModel.received_at.asc(), NotificationModel.id.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
            .cte("expired")
        )
        stmt = (
            update(NotificationModel)
            .where(
                NotificationModel.id == expired.c.id,
                NotificationModel.state == NotificationState.PENDING,
            )
            .values(state=NotificationState.UNDELIVERED, updated_at=now_expr)
            .returning(NotificationModel)
        )
        with self._transaction() as session:
            items = [NotificationMapper.to_dto(model) for model in session.scalars(stmt).all()]
        items.sort(key=lambda item: (item.received_at, item.id))
        return items

    def cancel_pending_notifications(
        self, subscriber_id: UUID, *, now: datetime | None = None
    ) -> int:
        now_expr = _now_expr(now)
        stmt = (
            update(NotificationModel)
            .where(
                NotificationModel.subscriber_id == subscriber_id,
                NotificationModel.state == NotificationState.PENDING,
            )
            .values(state=NotificationState.CANCELLED, updated_at=now_expr)
        )
        with self._transaction() as session:
            return int(session.execute(stmt).rowcount or 0)

    def count_notifications_by_state(self) -> dict[NotificationState, int]:
        stmt = select(NotificationModel.state, func.count()).group_by(NotificationModel.state)
        with self._transaction() as session:
            rows = session.execute(stmt).all()
        counts = {state: 0 for state in NotificationState}
        for state_value, count in rows:
            counts[NotificationState(state_value)] = count
        return counts
