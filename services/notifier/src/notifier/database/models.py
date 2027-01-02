from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    MetaData,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    # Имена ограничений фиксированы, чтобы миграции могли на них ссылаться.
    metadata = MetaData(
        naming_convention={
            "pk": "pk_%(table_name)s",
            "uq": "uq_%(table_name)s_%(column_0_N_name)s",
            "fk": "fk_%(table_name)s_%(column_0_N_name)s_%(referred_table_name)s",
        }
    )


class NotificationModel(Base):
    """Уведомление сервиса-пользователя и состояние его доставки."""

    __tablename__ = "notifications"
    __table_args__ = (
        CheckConstraint("type <> ''", name="ck_notifications_non_empty_type"),
        CheckConstraint(
            "jsonb_typeof(payload) = 'object'",
            name="ck_notifications_payload_is_object",
        ),
        CheckConstraint(
            "state IN ('pending', 'delivered', 'undelivered', 'cancelled')",
            name="ck_notifications_valid_state",
        ),
        CheckConstraint(
            "retry_interval_seconds > 0",
            name="ck_notifications_positive_retry_interval",
        ),
        CheckConstraint(
            "attempts >= 0",
            name="ck_notifications_non_negative_attempts",
        ),
        # Взятие в отправку, сброс расписания и отмена ожидающих уведомлений получателя.
        Index(
            "ix_notifications_pending_subscriber_next_attempt",
            "subscriber_id",
            "next_attempt_at",
            postgresql_where=text("state = 'pending'"),
        ),
        # Периодическая рассылка сигнала по получателям с наступившим временем попытки.
        Index(
            "ix_notifications_pending_next_attempt",
            "next_attempt_at",
            "subscriber_id",
            postgresql_where=text("state = 'pending'"),
        ),
        # Перевод просроченных уведомлений старше недельного срока в «не доставлено».
        Index(
            "ix_notifications_pending_received_at",
            "received_at",
            postgresql_where=text("state = 'pending'"),
        ),
        # Подсчет уведомлений по состояниям для метрик Prometheus.
        Index("ix_notifications_state", "state"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    subscriber_id: Mapped[UUID]
    type: Mapped[str] = mapped_column(Text)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    state: Mapped[str] = mapped_column(Text)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    retry_interval_seconds: Mapped[int] = mapped_column(BigInteger)
    attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
