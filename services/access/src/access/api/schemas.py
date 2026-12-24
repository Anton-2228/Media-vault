from datetime import datetime
from typing import Any
from urllib.parse import unquote
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class ClientHeaders(BaseModel):
    """Заголовки, которые gateway ставит по ответу сервиса авторизации на проверку
    bearer-token. Одноименные заголовки из входящего запроса gateway удаляет."""

    x_client_id: UUID
    # Название в percent-кодировке UTF-8: значение заголовка не может содержать любые символы.
    x_client_name: str = Field(min_length=1)

    @field_validator("x_client_name")
    @classmethod
    def decode_name(cls, name: str) -> str:
        return unquote(name, errors="strict")


class IssuedIdResponse(BaseModel):
    operation_id: UUID
    expires_at: datetime


class UploadResponse(BaseModel):
    operation_id: UUID
    state: str
    # Токен, адрес и срок есть, только пока операция ждет загрузку (в `created`).
    upload_token: str | None
    upload_url: str | None
    expires_at: datetime | None


class DownloadFile(BaseModel):
    file_id: UUID
    download_token: str
    download_url: str


class DownloadResponse(BaseModel):
    operation_id: UUID
    files: list[DownloadFile]
    # ttl токенов — крайний срок операции в `created`.
    expires_at: datetime


class OperationResponse(BaseModel):
    operation_id: UUID
    type: str
    state: str


class OperationStatusResponse(OperationResponse):
    # Почему операция откачена, если причина в присланном файле: `code` и подробности.
    failure: dict[str, Any] | None
