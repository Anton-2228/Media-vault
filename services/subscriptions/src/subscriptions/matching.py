"""Подбор подписок по событию об изменении и расчет детерминированного id уведомления."""

import unicodedata
from enum import StrEnum
from typing import Any, Literal
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import BaseModel, model_validator

from subscriptions.database.dto import ChangeType
from subscriptions.database.interface import SubscriptionsDatabase

CHANGE_NOTIFICATION_NAMESPACE = uuid5(NAMESPACE_URL, "media-vault:subscriptions:file-change")


class NotificationType(StrEnum):
    """Виды уведомлений сервиса подписок."""

    FILE_CHANGE = "file_change"


def change_notification_id(*, operation_id: UUID, file_id: UUID, subscription_id: UUID) -> UUID:
    """Детерминированный id уведомления из id операции, id файла и id подписки."""
    return uuid5(CHANGE_NOTIFICATION_NAMESPACE, f"{operation_id}:{file_id}:{subscription_id}")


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


class FileChangeNotification(BaseModel):
    """Уведомление об изменении файла для одного подписчика по сработавшей подписке."""

    notification_id: UUID
    type: Literal[NotificationType.FILE_CHANGE] = NotificationType.FILE_CHANGE
    subscriber_id: UUID
    subscription_id: UUID
    change_type: ChangeType
    operation_id: UUID
    file_id: UUID
    client_id: UUID
    client_name: str
    metadata: dict[str, Any]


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
