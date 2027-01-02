from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any
from uuid import UUID

from notifier.database.dto import NotificationDTO, NotificationState

DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS = 60
DEFAULT_RETRY_BACKOFF_FACTOR = 2
DEFAULT_CLAIM_LIMIT = 100
DEFAULT_BATCH_SIZE = 100


class NotifierDatabase(ABC):
    """Интерфейс синхронного модуля базы данных сервиса-нотифайера.

    Методы вызываются напрямую из задач Celery и фонового консьюмера Kafka,
    а из асинхронных обработчиков FastAPI/WebSocket — через поток (`asyncio.to_thread`),
    чтобы не блокировать цикл событий.
    """

    @abstractmethod
    def close(self) -> None:
        """Закрыть пул соединений с базой данных."""

    @abstractmethod
    def create_notification(
        self,
        *,
        notification_id: UUID,
        subscriber_id: UUID,
        notification_type: str,
        payload: dict[str, Any],
        retry_interval_seconds: int = DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
    ) -> NotificationDTO:
        """Сохранить новое уведомление в состоянии `pending`."""

    @abstractmethod
    def insert_notification_if_absent(
        self,
        *,
        notification_id: UUID,
        subscriber_id: UUID,
        notification_type: str,
        payload: dict[str, Any],
        retry_interval_seconds: int = DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
    ) -> NotificationDTO | None:
        """Идемпотентно вставить уведомление; вернуть `None`, если такой `id` уже есть."""

    @abstractmethod
    def get_notification(self, notification_id: UUID) -> NotificationDTO:
        """Прочитать уведомление по id; бросает `NotificationNotFoundError`, если его нет."""

    @abstractmethod
    def list_notifications(self, subscriber_id: UUID) -> list[NotificationDTO]:
        """Вернуть уведомления получателя в порядке получения."""

    @abstractmethod
    def claim_due_notifications(
        self,
        subscriber_id: UUID,
        *,
        limit: int = DEFAULT_CLAIM_LIMIT,
        backoff_factor: int = DEFAULT_RETRY_BACKOFF_FACTOR,
        now: datetime | None = None,
    ) -> list[NotificationDTO]:
        """Одним запросом взять ожидающие уведомления получателя с наступившим временем попытки."""

    @abstractmethod
    def acknowledge_notification(
        self, notification_id: UUID, *, subscriber_id: UUID, now: datetime | None = None
    ) -> NotificationDTO | None:
        """Пометить уведомление доставленным, только если оно еще в состоянии `pending`."""

    @abstractmethod
    def reset_retry_schedule(
        self,
        subscriber_id: UUID,
        *,
        initial_retry_interval_seconds: int = DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS,
        now: datetime | None = None,
    ) -> int:
        """Одним запросом сбросить `next_attempt_at` и интервал ожидающих уведомлений получателя."""

    @abstractmethod
    def list_due_subscribers(
        self,
        *,
        limit: int = DEFAULT_BATCH_SIZE,
        after_subscriber_id: UUID | None = None,
        now: datetime | None = None,
    ) -> list[UUID]:
        """Вернуть порцию получателей с ожидающими уведомлениями с наступившим временем попытки."""

    @abstractmethod
    def expire_old_notifications(
        self,
        *,
        max_delivery_seconds: int,
        limit: int = DEFAULT_BATCH_SIZE,
        now: datetime | None = None,
    ) -> list[NotificationDTO]:
        """Атомарно перевести порцию просроченных ожидающих уведомлений в `undelivered`."""

    @abstractmethod
    def cancel_pending_notifications(
        self, subscriber_id: UUID, *, now: datetime | None = None
    ) -> int:
        """Одним запросом отменить все ожидающие уведомления отозванного сервиса-пользователя."""

    @abstractmethod
    def count_notifications_by_state(self) -> dict[NotificationState, int]:
        """Посчитать количество уведомлений в каждом состоянии для метрик Prometheus."""
