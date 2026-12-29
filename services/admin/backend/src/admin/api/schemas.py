from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import AfterValidator, BaseModel, Field

from admin.auth_client import Application, Client
from admin.sessions import AdminSession


def _validate_username(value: str) -> str:
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 128 or any(ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise ValueError("invalid username")
    return cleaned


def _validate_password(value: str) -> str:
    if not value or len(value) > 256 or "\x00" in value:
        raise ValueError("invalid password")
    return value


def _validate_reason(value: str) -> str:
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 2000 or "\x00" in cleaned:
        raise ValueError("invalid reason")
    return cleaned


class LoginRequest(BaseModel):
    """Запрос входа администратора. Пароль скрыт из repr."""

    username: Annotated[str, AfterValidator(_validate_username)]
    password: Annotated[str, Field(repr=False), AfterValidator(_validate_password)]


class ReasonRequest(BaseModel):
    """Причина отклонения заявки или отзыва регистрации сервиса-пользователя."""

    reason: Annotated[str, AfterValidator(_validate_reason)]


class SessionResponse(BaseModel):
    """Сведения о текущей сессии администратора."""

    admin_id: UUID
    username: str
    expires_at: datetime

    @classmethod
    def from_session(cls, session: AdminSession) -> SessionResponse:
        return cls(
            admin_id=session.admin_id, username=session.username, expires_at=session.expires_at
        )


class ApplicationsResponse(BaseModel):
    applications: list[Application]


class ClientsResponse(BaseModel):
    clients: list[Client]
