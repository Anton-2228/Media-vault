from datetime import datetime
from typing import Annotated
from urllib.parse import unquote
from uuid import UUID

from pydantic import AfterValidator, BaseModel, Field, field_validator, model_validator

from subscriptions import naming
from subscriptions.database.dto import ChangeType, SubscriptionDTO, SubscriptionFilters
from subscriptions.service import AuthOrderAction


class ClientHeaders(BaseModel):
    """Заголовки сервиса-пользователя от gateway после проверки bearer-token."""

    x_client_id: UUID
    x_client_name: str = Field(min_length=1)

    @field_validator("x_client_name")
    @classmethod
    def _decode_name(cls, name: str) -> str:
        decoded = unquote(name, errors="strict")
        if not decoded:
            raise ValueError("x-client-name must not be empty")
        return decoded


class SubscriptionFiltersSchema(BaseModel):
    """Фильтры подписки в запросе и ответе API; незнакомые поля запроса игнорируются."""

    client_id: UUID | None = None
    client_name: Annotated[str, AfterValidator(naming.client_name)] | None = None
    source: Annotated[list[str], AfterValidator(naming.source)] | None = None
    extension: Annotated[str, AfterValidator(naming.extension)] | None = None

    @model_validator(mode="after")
    def _check_single_client_filter(self) -> SubscriptionFiltersSchema:
        if self.client_id is not None and self.client_name is not None:
            raise ValueError("client_id and client_name filters cannot both be set")
        return self

    def to_dto(self) -> SubscriptionFilters:
        return SubscriptionFilters(
            client_id=self.client_id,
            client_name=self.client_name,
            source="/".join(self.source) if self.source is not None else None,
            extension=self.extension,
        )

    @classmethod
    def from_dto(cls, filters: SubscriptionFilters) -> SubscriptionFiltersSchema:
        return cls.model_construct(
            client_id=filters.client_id,
            client_name=filters.client_name,
            source=filters.source.split("/") if filters.source is not None else None,
            extension=filters.extension,
        )


class SubscriptionRequest(BaseModel):
    """Запрос на создание или изменение подписки."""

    change_type: ChangeType
    filters: SubscriptionFiltersSchema = Field(default_factory=SubscriptionFiltersSchema)


class SubscriptionResponse(BaseModel):
    """Представление подписки в ответе API."""

    subscription_id: UUID
    change_type: ChangeType
    filters: SubscriptionFiltersSchema
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_dto(cls, dto: SubscriptionDTO) -> SubscriptionResponse:
        return cls(
            subscription_id=dto.id,
            change_type=dto.change_type,
            filters=SubscriptionFiltersSchema.from_dto(dto.filters),
            created_at=dto.created_at,
            updated_at=dto.updated_at,
        )


class SubscriptionsListResponse(BaseModel):
    """Список подписок сервиса-пользователя."""

    subscriptions: list[SubscriptionResponse]


class AuthOrderRequest(BaseModel):
    """Исходящее поручение сервиса авторизации; незнакомые поля игнорируются."""

    order_id: UUID
    action: AuthOrderAction
    client_id: UUID
    client_name: str = Field(min_length=1)
