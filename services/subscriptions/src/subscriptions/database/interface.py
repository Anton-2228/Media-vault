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

    @abstractmethod
    def update_subscription(
        self,
        *,
        subscription_id: UUID,
        subscriber_id: UUID,
        change_type: ChangeType,
        filters: SubscriptionFilters,
    ) -> SubscriptionDTO:
        """Обновить подписку владельца; бросает `SubscriptionNotFoundError`, если ее нет."""

    @abstractmethod
    def delete_subscription(self, subscription_id: UUID, *, subscriber_id: UUID) -> None:
        """Удалить подписку владельца; бросает `SubscriptionNotFoundError`, если ее нет."""

    @abstractmethod
    def find_matching_subscriptions(
        self,
        *,
        change_type: ChangeType,
        client_id: UUID,
        client_name: str,
        source: str,
        extension: str,
    ) -> list[SubscriptionDTO]:
        """Подобрать все подписки, фильтры которых срабатывают на указанное событие."""

    @abstractmethod
    def delete_subscriber_subscriptions(self, subscriber_id: UUID) -> int:
        """Удалить все подписки указанного сервиса-пользователя и вернуть их количество."""

    @abstractmethod
    def find_subscriptions_referencing_client(
        self, *, client_id: UUID, client_name: str
    ) -> list[SubscriptionDTO]:
        """Найти подписки других сервисов-пользователей с фильтром на указанного по id или имени."""
