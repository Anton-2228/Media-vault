from abc import ABC, abstractmethod
from typing import Any
from uuid import UUID

from notifier.database.dto import NotificationDTO

DEFAULT_INITIAL_RETRY_INTERVAL_SECONDS = 60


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
    def get_notification(self, notification_id: UUID) -> NotificationDTO:
        """Прочитать уведомление по id; бросает `NotificationNotFoundError`, если его нет."""

    @abstractmethod
    def list_notifications(self, subscriber_id: UUID) -> list[NotificationDTO]:
        """Вернуть уведомления получателя в порядке получения."""
