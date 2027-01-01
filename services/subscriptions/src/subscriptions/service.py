"""Управление подписками сервисов-пользователей."""

import logging
from dataclasses import dataclass
from uuid import UUID, uuid4

from subscriptions.database.dto import ChangeType, SubscriptionDTO, SubscriptionFilters
from subscriptions.database.interface import SubscriptionsDatabase

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Client:
    """Сервис-пользователь из заголовков gateway после проверки bearer-token."""

    id: UUID
    name: str


class SubscriptionsService:
    """Создание, просмотр, изменение и удаление подписок владельца."""

    def __init__(self, database: SubscriptionsDatabase) -> None:
        self._database = database

    def create(
        self, client: Client, *, change_type: ChangeType, filters: SubscriptionFilters
    ) -> SubscriptionDTO:
        sub = self._database.create_subscription(
            subscription_id=uuid4(),
            subscriber_id=client.id,
            change_type=change_type,
            filters=filters,
        )
        self._log("subscription created", client, sub.id, sub.change_type)
        return sub

    def list(self, client: Client) -> list[SubscriptionDTO]:
        return self._database.list_subscriptions(client.id)

    def get(self, client: Client, subscription_id: UUID) -> SubscriptionDTO:
        return self._database.get_subscription(subscription_id, subscriber_id=client.id)

    def update(
        self,
        client: Client,
        subscription_id: UUID,
        *,
        change_type: ChangeType,
        filters: SubscriptionFilters,
    ) -> SubscriptionDTO:
        sub = self._database.update_subscription(
            subscription_id=subscription_id,
            subscriber_id=client.id,
            change_type=change_type,
            filters=filters,
        )
        self._log("subscription updated", client, sub.id, sub.change_type)
        return sub

    def delete(self, client: Client, subscription_id: UUID) -> None:
        self._database.delete_subscription(subscription_id, subscriber_id=client.id)
        self._log("subscription deleted", client, subscription_id)

    @staticmethod
    def _log(
        message: str, client: Client, subscription_id: UUID, change_type: ChangeType | None = None
    ) -> None:
        extra: dict[str, object] = {"client_id": client.id, "subscription_id": subscription_id}
        if change_type is not None:
            extra["change_type"] = change_type.value
        logger.info(message, extra=extra)
