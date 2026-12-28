from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import AfterValidator, BaseModel

from auth.database.dto import ApplicationDTO, ApplicationState, ClientDTO, ClientState

_MAX_NAME_LENGTH = 128
_MAX_TEXT_LENGTH = 2000


def _validate_name(value: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("name must not be empty")
    if len(cleaned) > _MAX_NAME_LENGTH:
        raise ValueError(f"name must be at most {_MAX_NAME_LENGTH} characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise ValueError("name must not contain control characters")
    return cleaned


def _validate_text(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    if len(cleaned) > _MAX_TEXT_LENGTH:
        raise ValueError(f"{field_name} must be at most {_MAX_TEXT_LENGTH} characters")
    if "\x00" in cleaned:
        raise ValueError(f"{field_name} must not contain null bytes")
    return cleaned


def _validate_description(value: str) -> str:
    return _validate_text(value, "description")


def _validate_reason(value: str) -> str:
    return _validate_text(value, "reason")


class SubmitApplicationRequest(BaseModel):
    """Запрос на подачу заявки на регистрацию сервиса-пользователя."""

    name: Annotated[str, AfterValidator(_validate_name)]
    description: Annotated[str, AfterValidator(_validate_description)]


class RejectApplicationRequest(BaseModel):
    """Запрос администратора на отклонение заявки с указанием причины."""

    reason: Annotated[str, AfterValidator(_validate_reason)]


class ApplicationCreatedResponse(BaseModel):
    """Ответ на подачу заявки: содержит непредсказуемый id, по которому запрашивается статус."""

    application_id: UUID
    name: str
    state: ApplicationState
    created_at: datetime


class ApplicationStatusResponse(BaseModel):
    """Статус заявки на регистрацию. Учетные данные заполняются ровно один раз при выдаче."""

    application_id: UUID
    name: str
    state: ApplicationState
    rejection_reason: str | None = None
    client_id: UUID | None = None
    secret: str | None = None


class ApplicationAdminResponse(BaseModel):
    """Представление заявки во внутреннем API для администратора."""

    application_id: UUID
    name: str
    description: str
    state: ApplicationState
    rejection_reason: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_dto(cls, dto: ApplicationDTO) -> ApplicationAdminResponse:
        return cls(application_id=dto.id, **dto.model_dump(exclude={"id"}))


class ApplicationsListResponse(BaseModel):
    """Список заявок во внутреннем API для администратора."""

    applications: list[ApplicationAdminResponse]


class ClientAdminResponse(BaseModel):
    """Представление зарегистрированного сервиса-пользователя во внутреннем API."""

    client_id: UUID
    name: str
    description: str
    state: ClientState
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_dto(cls, dto: ClientDTO) -> ClientAdminResponse:
        return cls(client_id=dto.id, **dto.model_dump(exclude={"id", "secret_hash"}))


class ClientsListResponse(BaseModel):
    """Список зарегистрированных сервисов-пользователей во внутреннем API."""

    clients: list[ClientAdminResponse]
