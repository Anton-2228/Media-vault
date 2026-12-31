from abc import ABC, abstractmethod
from uuid import UUID

from subscriptions.database.dto import ChangeType, SubscriptionDTO, SubscriptionFilters


class SubscriptionsDatabase(ABC):
    """Интерфейс модуля базы данных сервиса подписок."""

    @abstractmethod
    def close(self) -> None:
        """Закрыть пул соединений с базой данных."""

    @abstractmethod
    def create_subscription(
        self,
        *,
        subscription_id: UUID,
        subscriber_id: UUID,
        change_type: ChangeType,
        filters: SubscriptionFilters,
    ) -> SubscriptionDTO:
        """Создать подписку с заданным случайным UUID."""

    @abstractmethod
    def get_subscription(self, subscription_id: UUID, *, subscriber_id: UUID) -> SubscriptionDTO:
        """Прочитать подписку владельца; бросает `SubscriptionNotFoundError`, если ее нет."""

    @abstractmethod
    def list_subscriptions(self, subscriber_id: UUID) -> list[SubscriptionDTO]:
        """Вернуть подписки сервиса-пользователя от новых к старым."""
