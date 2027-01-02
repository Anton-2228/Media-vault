from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field


class NotificationState(StrEnum):
    """Состояния доставки уведомления сервиса-пользователя."""

    PENDING = "pending"
    DELIVERED = "delivered"
    UNDELIVERED = "undelivered"
    CANCELLED = "cancelled"


class NotificationDTO(BaseModel):
    """Уведомление для сервиса-пользователя и его текущее расписание ретраев."""

    id: UUID
    subscriber_id: UUID
    type: str = Field(min_length=1)
    payload: dict[str, Any]
    state: NotificationState
    received_at: datetime
    next_attempt_at: datetime
    retry_interval_seconds: int = Field(gt=0)
    attempts: int = Field(0, ge=0)
    updated_at: datetime
