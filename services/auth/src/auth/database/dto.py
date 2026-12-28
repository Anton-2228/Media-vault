from datetime import datetime
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class ApplicationState(StrEnum):
    """Состояния заявки на регистрацию сервиса-пользователя."""

    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    ISSUED = "issued"


class ApplicationDTO(BaseModel):
    """Заявка на регистрацию сервиса-пользователя."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    description: str
    state: ApplicationState
    rejection_reason: str | None
    created_at: datetime
    updated_at: datetime
