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


class OutboxTarget(StrEnum):
    """Сервис-получатель исходящего поручения."""

    SUBSCRIPTIONS = "subscriptions"
    NOTIFIER = "notifier"


class OutboxAction(StrEnum):
    """Событие, о котором сервис авторизации оповещает соседний сервис."""

    REVOKE = "revoke"
    BLOCK = "block"


class OutboxState(StrEnum):
    """Состояние доставки исходящего поручения."""

    PENDING = "pending"
    DELIVERED = "delivered"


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
    revocation_reason: str | None = None
    token_version: int = 1
    created_at: datetime
    updated_at: datetime


class OutboxOrderDTO(BaseModel):
    """Исходящее поручение соседнему сервису об отзыве или блокировке."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    target: OutboxTarget
    action: OutboxAction
    client_id: UUID
    client_name: str
    state: OutboxState
    attempts: int
    next_attempt_at: datetime
    delivered_at: datetime | None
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


class OutboxMetricsDTO(BaseModel):
    """Срез состояния таблицы исходящих поручений для метрик Prometheus."""

    counts_by_state: dict[OutboxState, int]
    oldest_pending_age_seconds: float
