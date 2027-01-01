"""Управление подписками сервисов-пользователей."""

import logging
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID, uuid4

from subscriptions.database.dto import ChangeType, SubscriptionDTO, SubscriptionFilters
from subscriptions.database.interface import SubscriptionsDatabase
from subscriptions.kafka import KafkaSendError, Producer
from subscriptions.matching import (
    AffectedSubscription,
    ClientRevokedNotification,
    MatchKind,
    revocation_notification_id,
)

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


class AuthOrderAction(StrEnum):
    """Действия входящих поручений сервиса авторизации, поддерживаемые сервисом подписок."""

    REVOKE = "revoke"


class RevocationService:
    """Обработка исходящих поручений сервиса авторизации об отзыве регистрации."""

    def __init__(
        self, database: SubscriptionsDatabase, producer: Producer, *, notifications_topic: str
    ) -> None:
        self._database = database
        self._producer = producer
        self._notifications_topic = notifications_topic

    def handle_order(
        self, *, order_id: UUID, action: AuthOrderAction, client_id: UUID, client_name: str
    ) -> None:
        ctx: dict[str, object] = {"order_id": order_id, "client_id": client_id}
        if action is not AuthOrderAction.REVOKE:
            raise ValueError(f"unsupported auth order action: {action}")

        deleted = self._database.delete_subscriber_subscriptions(client_id)
        referencing = self._database.find_subscriptions_referencing_client(
            client_id=client_id, client_name=client_name
        )
        notifications = self._build_notifications(client_id, client_name, referencing)
        for note in notifications:
            try:
                self._producer.send(
                    self._notifications_topic, note.subscriber_id, note.to_kafka_message()
                )
            except KafkaSendError as error:
                logger.error(
                    "failed to publish revocation notification",
                    extra=ctx
                    | {
                        "subscriber_id": note.subscriber_id,
                        "notification_id": note.notification_id,
                        "error": str(error),
                    },
                )
                raise

        logger.info(
            "revocation order processed",
            extra=ctx
            | {"deleted_subscriptions": deleted, "notifications_sent": len(notifications)},
        )

    @staticmethod
    def _build_notifications(
        revoked_client_id: UUID, revoked_client_name: str, subscriptions: list[SubscriptionDTO]
    ) -> list[ClientRevokedNotification]:
        by_subscriber: dict[UUID, list[AffectedSubscription]] = {}
        for sub in subscriptions:
            kind = (
                MatchKind.CLIENT_ID
                if sub.filters.client_id == revoked_client_id
                else MatchKind.CLIENT_NAME
            )
            by_subscriber.setdefault(sub.subscriber_id, []).append(
                AffectedSubscription(subscription_id=sub.id, matched_by=kind)
            )
        return [
            ClientRevokedNotification(
                notification_id=revocation_notification_id(
                    revoked_client_id=revoked_client_id, subscriber_id=subscriber_id
                ),
                subscriber_id=subscriber_id,
                revoked_client_id=revoked_client_id,
                revoked_client_name=revoked_client_name,
                subscriptions=affected,
            )
            for subscriber_id, affected in by_subscriber.items()
        ]
