"""Клиент внутреннего API сервиса авторизации (`/admin/*`).

Модели контракта здесь собственные: сервисы не импортируют код друг друга. Контракт задает
`auth` (`services/auth/README.md`, раздел «Внутренний API для администратора»). Незнакомые поля
ответов игнорируются.
"""

from abc import ABC, abstractmethod
from datetime import datetime
from enum import StrEnum
from typing import Any, TypeVar
from uuid import UUID

import httpx2 as httpx
from pydantic import BaseModel, Field, ValidationError


class ApplicationState(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    ISSUED = "issued"


class ClientState(StrEnum):
    ACTIVE = "active"
    BLOCKED = "blocked"
    REVOKED = "revoked"


class AdminIdentity(BaseModel):
    """Учетная запись администратора, подтвержденная сервисом авторизации."""

    admin_id: UUID
    username: str


class Application(BaseModel):
    """Заявка на регистрацию. Поле state — строка для совместимости с новыми состояниями."""

    application_id: UUID
    name: str
    description: str
    state: str
    rejection_reason: str | None = None
    created_at: datetime
    updated_at: datetime


class Client(BaseModel):
    """Зарегистрированный сервис-пользователь. Поле state — строка для совместимости."""

    client_id: UUID
    name: str
    description: str
    state: str
    revocation_reason: str | None = None
    created_at: datetime
    updated_at: datetime


class ReissuedSecret(BaseModel):
    """Ответ перевыпуска секрета. Секрет скрыт из repr, не сохраняется и не логируется."""

    client_id: UUID
    name: str
    state: str
    secret: str = Field(repr=False)


class _ApplicationsEnvelope(BaseModel):
    applications: list[Application]


class _ClientsEnvelope(BaseModel):
    clients: list[Client]


class AuthInvalidCredentialsError(Exception):
    """Сервис авторизации отклонил учетные данные администратора (401)."""


class AuthNotFoundError(Exception):
    """Заявка или сервис-пользователь не найдены в сервисе авторизации (404)."""


class AuthStateConflictError(Exception):
    """Действие недопустимо для текущего состояния сущности (409)."""

    def __init__(self, actual_state: str | None = None) -> None:
        super().__init__(actual_state or "invalid_state")
        self.actual_state = actual_state


class AuthValidationError(Exception):
    """Сервис авторизации отклонил запрос по правилам валидации (422)."""

    def __init__(self, detail: list[dict[str, Any]]) -> None:
        super().__init__("validation_error")
        self.detail = detail


class AuthUnavailableError(Exception):
    """Сервис авторизации недоступен или вернул неожиданный ответ."""


_ModelT = TypeVar("_ModelT", bound=BaseModel)


class AuthClient(ABC):
    """Интерфейс клиента внутреннего API сервиса авторизации."""

    @abstractmethod
    def login(self, *, username: str, password: str) -> AdminIdentity: ...
    @abstractmethod
    def list_applications(self, *, state: ApplicationState | None = None) -> list[Application]: ...
    @abstractmethod
    def approve_application(self, application_id: UUID) -> Application: ...
    @abstractmethod
    def reject_application(self, application_id: UUID, *, reason: str) -> Application: ...
    @abstractmethod
    def list_clients(self, *, state: ClientState | None = None) -> list[Client]: ...
    @abstractmethod
    def block_client(self, client_id: UUID) -> Client: ...
    @abstractmethod
    def unblock_client(self, client_id: UUID) -> Client: ...
    @abstractmethod
    def revoke_client(self, client_id: UUID, *, reason: str) -> Client: ...
    @abstractmethod
    def reissue_client_secret(self, client_id: UUID) -> ReissuedSecret: ...
    @abstractmethod
    def close(self) -> None: ...


class HttpAuthClient(AuthClient):
    """Синхронный HTTP-клиент внутреннего API `/admin/*` сервиса `auth`."""

    def __init__(
        self, base_url: str, *, timeout: float = 10.0, http_client: httpx.Client | None = None
    ) -> None:
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout)

    def login(self, *, username: str, password: str) -> AdminIdentity:
        return self._call(
            AdminIdentity,
            "POST",
            "/admin/login",
            payload={"username": username, "password": password},
        )

    def list_applications(self, *, state: ApplicationState | None = None) -> list[Application]:
        params = {"state": state.value} if state is not None else None
        return self._call(
            _ApplicationsEnvelope, "GET", "/admin/applications", params=params
        ).applications

    def approve_application(self, application_id: UUID) -> Application:
        return self._call(Application, "POST", f"/admin/applications/{application_id}/approve")

    def reject_application(self, application_id: UUID, *, reason: str) -> Application:
        return self._call(
            Application,
            "POST",
            f"/admin/applications/{application_id}/reject",
            payload={"reason": reason},
        )

    def list_clients(self, *, state: ClientState | None = None) -> list[Client]:
        params = {"state": state.value} if state is not None else None
        return self._call(_ClientsEnvelope, "GET", "/admin/clients", params=params).clients

    def block_client(self, client_id: UUID) -> Client:
        return self._call(Client, "POST", f"/admin/clients/{client_id}/block")

    def unblock_client(self, client_id: UUID) -> Client:
        return self._call(Client, "POST", f"/admin/clients/{client_id}/unblock")

    def revoke_client(self, client_id: UUID, *, reason: str) -> Client:
        return self._call(
            Client, "POST", f"/admin/clients/{client_id}/revoke", payload={"reason": reason}
        )

    def reissue_client_secret(self, client_id: UUID) -> ReissuedSecret:
        return self._call(ReissuedSecret, "POST", f"/admin/clients/{client_id}/reissue-secret")

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _call(
        self,
        model: type[_ModelT],
        method: str,
        path: str,
        *,
        params: dict[str, str] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> _ModelT:
        try:
            response = self._client.request(method, path, params=params, json=payload)
        except httpx.HTTPError as error:
            raise AuthUnavailableError("auth request failed") from error

        if response.status_code == 200:
            body = self._read_json(response)
            if not isinstance(body, dict):
                raise AuthUnavailableError("auth returned non-object json")
            try:
                return model.model_validate(body)
            except ValidationError as error:
                # Текст ошибки Pydantic не пробрасывается, чтобы исключить утечку секрета.
                raise AuthUnavailableError("auth response does not match contract") from error
        if response.status_code == 401:
            raise AuthInvalidCredentialsError()
        if response.status_code == 404:
            raise AuthNotFoundError()
        if response.status_code == 409:
            body = self._read_json(response, allow_invalid=True)
            actual = body.get("state") if isinstance(body, dict) else None
            raise AuthStateConflictError(actual if isinstance(actual, str) else None)
        if response.status_code == 422:
            body = self._read_json(response, allow_invalid=True)
            raw = body.get("detail") if isinstance(body, dict) else None
            detail = (
                [
                    {k: item[k] for k in ("type", "loc", "msg") if k in item}
                    for item in raw
                    if isinstance(item, dict)
                ]
                if isinstance(raw, list)
                else []
            )
            raise AuthValidationError(detail)
        raise AuthUnavailableError(f"auth returned HTTP {response.status_code}")

    @staticmethod
    def _read_json(response: httpx.Response, *, allow_invalid: bool = False) -> Any:
        try:
            return response.json()
        except ValueError as error:
            if allow_invalid:
                return None
            raise AuthUnavailableError("auth returned invalid json") from error
