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


class ClientState(StrEnum):
    """Состояния зарегистрированного сервиса-пользователя."""

    ACTIVE = "active"
    BLOCKED = "blocked"
    REVOKED = "revoked"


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


class ClientDTO(BaseModel):
    """Зарегистрированный сервис-пользователь."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    description: str
    state: ClientState
    secret_hash: str | None
    token_version: int = 1
    created_at: datetime
    updated_at: datetime


class AdminDTO(BaseModel):
    """Учетная запись администратора системы."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    username: str
    password_hash: str
    created_at: datetime
    updated_at: datetime
