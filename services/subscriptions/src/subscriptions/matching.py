"""Подбор подписок по событию об изменении и расчет детерминированного id уведомления."""

import unicodedata
from enum import StrEnum
from typing import Any, Literal
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import BaseModel, model_validator

from subscriptions.database.dto import ChangeType
from subscriptions.database.interface import SubscriptionsDatabase

CHANGE_NOTIFICATION_NAMESPACE = uuid5(NAMESPACE_URL, "media-vault:subscriptions:file-change")
REVOCATION_NOTIFICATION_NAMESPACE = uuid5(NAMESPACE_URL, "media-vault:subscriptions:client-revoked")
NOTIFICATION_FORMAT_VERSION = 1


class NotificationType(StrEnum):
    """Виды уведомлений сервиса подписок."""

    FILE_CHANGE = "file_change"
    CLIENT_REVOKED = "client_revoked"


class MatchKind(StrEnum):
    """По какому фильтру подписка ссылалась на отозванный сервис-пользователь."""

    CLIENT_ID = "client_id"
    CLIENT_NAME = "client_name"


def change_notification_id(*, operation_id: UUID, file_id: UUID, subscription_id: UUID) -> UUID:
    """Детерминированный id уведомления из id операции, id файла и id подписки."""
    return uuid5(CHANGE_NOTIFICATION_NAMESPACE, f"{operation_id}:{file_id}:{subscription_id}")


def revocation_notification_id(*, revoked_client_id: UUID, subscriber_id: UUID) -> UUID:
    """Детерминированный id служебного уведомления об отзыве из id отозванного и id подписчика."""
    return uuid5(REVOCATION_NOTIFICATION_NAMESPACE, f"{revoked_client_id}:{subscriber_id}")


class ChangeEvent(BaseModel):
    """Событие об изменении по контракту сервиса доступа; незнакомые поля игнорируются."""

    format_version: int
    change_type: ChangeType
    file_id: UUID
    operation_id: UUID
    client_id: UUID
    client_name: str
    metadata: dict[str, Any]

    @model_validator(mode="after")
    def _validate_system_fields(self) -> ChangeEvent:
        system = self.metadata.get("system")
        if not isinstance(system, dict):
            raise ValueError("metadata.system must be an object")
        source = system.get("source")
        if (
            not isinstance(source, list)
            or not source
            or not all(isinstance(x, str) and x for x in source)
        ):
            raise ValueError("metadata.system.source must be a non-empty list of strings")
        if not isinstance(system.get("extension"), str):
            raise ValueError("metadata.system.extension must be a string")
        return self

    @property
    def source_path(self) -> str:
        return "/".join(
            unicodedata.normalize("NFC", item) for item in self.metadata["system"]["source"]
        )

    @property
    def extension(self) -> str:
        return unicodedata.normalize("NFC", self.metadata["system"]["extension"])


class _NotificationBase(BaseModel):
    """Общая оболочка уведомления для публикации в топик сервиса-нотифайера."""

    notification_id: UUID
    subscriber_id: UUID
    type: NotificationType

    def to_kafka_message(self) -> dict[str, Any]:
        """Сообщение для топика уведомлений сервиса-нотифайера."""
        payload = self.model_dump(mode="json", exclude={"notification_id", "subscriber_id", "type"})
        return {
            "format_version": NOTIFICATION_FORMAT_VERSION,
            "notification_id": str(self.notification_id),
            "subscriber_id": str(self.subscriber_id),
            "type": self.type.value,
            "payload": payload,
        }


class FileChangeNotification(_NotificationBase):
    """Уведомление об изменении файла для одного подписчика по сработавшей подписке."""

    type: Literal[NotificationType.FILE_CHANGE] = NotificationType.FILE_CHANGE
    subscription_id: UUID
    change_type: ChangeType
    operation_id: UUID
    file_id: UUID
    client_id: UUID
    client_name: str
    metadata: dict[str, Any]


class AffectedSubscription(BaseModel):
    """Подписка подписчика, ссылавшаяся на отозванный сервис-пользователь."""

    subscription_id: UUID
    matched_by: MatchKind


class ClientRevokedNotification(_NotificationBase):
    """Служебное уведомление подписчику об отзыве регистрации сервиса-пользователя."""

    type: Literal[NotificationType.CLIENT_REVOKED] = NotificationType.CLIENT_REVOKED
    revoked_client_id: UUID
    revoked_client_name: str
    subscriptions: list[AffectedSubscription]


class EventMatcher:
    """Подбирает сработавшие подписки по событию и формирует уведомления."""

    def __init__(self, database: SubscriptionsDatabase) -> None:
        self._database = database

    def match(self, event: ChangeEvent) -> list[FileChangeNotification]:
        matched = self._database.find_matching_subscriptions(
            change_type=event.change_type,
            client_id=event.client_id,
            client_name=event.client_name,
            source=event.source_path,
            extension=event.extension,
        )
        common = event.model_dump(
            include={
                "change_type",
                "operation_id",
                "file_id",
                "client_id",
                "client_name",
                "metadata",
            }
        )
        return [
            FileChangeNotification(
                notification_id=change_notification_id(
                    operation_id=event.operation_id, file_id=event.file_id, subscription_id=sub.id
                ),
                subscriber_id=sub.subscriber_id,
                subscription_id=sub.id,
                **common,
            )
            for sub in matched
        ]
