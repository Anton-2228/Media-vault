from datetime import datetime
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, model_validator


class ChangeType(StrEnum):
    """Виды изменений в файловом хранилище, на которые можно подписаться."""

    ADDED = "added"
    REPLACED = "replaced"
    METADATA_CHANGED = "metadata_changed"
    DELETED = "deleted"


class SubscriptionFilters(BaseModel):
    """Фильтры подписки; `None` означает отсутствие фильтра."""

    client_id: UUID | None = None
    client_name: str | None = None
    # Источник в форме Unicode NFC, элементы склеены через «/».
    source: str | None = None
    # Расширение файла без точки; пустая строка — файлы без расширения.
    extension: str | None = None

    @model_validator(mode="after")
    def _check_invariants(self) -> SubscriptionFilters:
        if self.client_id is not None and self.client_name is not None:
            raise ValueError("client_id and client_name filters cannot both be set")
        if self.client_name == "":
            raise ValueError("client_name filter cannot be empty")
        if self.source == "":
            raise ValueError("source filter cannot be empty")
        return self


class SubscriptionDTO(BaseModel):
    """Подписка сервиса-пользователя на изменения в файловом хранилище."""

    id: UUID
    subscriber_id: UUID
    change_type: ChangeType
    filters: SubscriptionFilters
    created_at: datetime
    updated_at: datetime
