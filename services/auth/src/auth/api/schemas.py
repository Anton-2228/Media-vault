from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import AfterValidator, BaseModel

from auth.database.dto import ApplicationState

_MAX_NAME_LENGTH = 128
_MAX_DESCRIPTION_LENGTH = 2000


def _validate_name(value: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("name must not be empty")
    if len(cleaned) > _MAX_NAME_LENGTH:
        raise ValueError(f"name must be at most {_MAX_NAME_LENGTH} characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise ValueError("name must not contain control characters")
    return cleaned


def _validate_description(value: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("description must not be empty")
    if len(cleaned) > _MAX_DESCRIPTION_LENGTH:
        raise ValueError(f"description must be at most {_MAX_DESCRIPTION_LENGTH} characters")
    if "\x00" in cleaned:
        raise ValueError("description must not contain null bytes")
    return cleaned


class SubmitApplicationRequest(BaseModel):
    """Запрос на подачу заявки на регистрацию сервиса-пользователя."""

    name: Annotated[str, AfterValidator(_validate_name)]
    description: Annotated[str, AfterValidator(_validate_description)]


class ApplicationCreatedResponse(BaseModel):
    """Ответ на подачу заявки: содержит непредсказуемый id, по которому запрашивается статус."""

    application_id: UUID
    name: str
    state: ApplicationState
    created_at: datetime


class ApplicationStatusResponse(BaseModel):
    """Статус заявки на регистрацию."""

    application_id: UUID
    name: str
    state: ApplicationState
    rejection_reason: str | None = None
