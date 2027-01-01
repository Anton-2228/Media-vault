"""Политика ретраев, модель входящего уведомления и сервис доставки."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from notifier.database.dto import NotificationDTO
from notifier.database.interface import (
    DEFAULT_CLAIM_LIMIT,
    DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
    DEFAULT_RETRY_BACKOFF_FACTOR,
    NotifierDatabase,
)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Экспоненциальная политика ретраев: первый через 1 минуту, дальше интервал удваивается."""

    initial_interval_seconds: int = DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS
    backoff_factor: int = DEFAULT_RETRY_BACKOFF_FACTOR

    def __post_init__(self) -> None:
        if self.initial_interval_seconds < 1 or self.backoff_factor < 1:
            raise ValueError("retry policy parameters must be at least 1")


class IncomingNotification(BaseModel):
    """Собственная модель уведомления из Kafka (контракт сервиса подписок)."""

    model_config = ConfigDict(extra="ignore")

    format_version: int = Field(ge=1)
    notification_id: UUID
    subscriber_id: UUID
    type: str = Field(min_length=1)
    payload: dict[str, Any]


class NotificationDeliveryService:
    """Координирует сохранение, взятие в отправку, подтверждение и сброс расписания уведомлений."""

    def __init__(self, database: NotifierDatabase, retry_policy: RetryPolicy) -> None:
        self._database = database
        self._retry_policy = retry_policy

    @property
    def retry_policy(self) -> RetryPolicy:
        return self._retry_policy

    def store_incoming(self, notification: IncomingNotification) -> NotificationDTO | None:
        return self._database.insert_notification_if_absent(
            notification_id=notification.notification_id,
            subscriber_id=notification.subscriber_id,
            notification_type=notification.type,
            payload=notification.payload,
            retry_interval_seconds=self._retry_policy.initial_interval_seconds,
        )

    def claim_due(
        self, subscriber_id: UUID, *, limit: int = DEFAULT_CLAIM_LIMIT, now: datetime | None = None
    ) -> list[NotificationDTO]:
        return self._database.claim_due_notifications(
            subscriber_id, limit=limit, backoff_factor=self._retry_policy.backoff_factor, now=now
        )

    def acknowledge(
        self, notification_id: UUID, *, subscriber_id: UUID, now: datetime | None = None
    ) -> NotificationDTO | None:
        return self._database.acknowledge_notification(
            notification_id, subscriber_id=subscriber_id, now=now
        )

    def reset_schedule(self, subscriber_id: UUID, *, now: datetime | None = None) -> int:
        return self._database.reset_retry_schedule(
            subscriber_id,
            initial_retry_interval_seconds=self._retry_policy.initial_interval_seconds,
            now=now,
        )
