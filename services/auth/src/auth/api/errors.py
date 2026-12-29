import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from auth.admins import AdminInvalidCredentialsError
from auth.database.errors import (
    ApplicationNameTakenError,
    ApplicationNotFoundError,
    ApplicationStateConflictError,
    ClientNotFoundError,
    ClientStateConflictError,
    DatabaseUnavailableError,
)
from auth.tokens import TokenRejectedError

logger = logging.getLogger(__name__)

_TOKEN_REJECTION_STATUS = {
    "invalid_credentials": status.HTTP_401_UNAUTHORIZED,
    "token_invalid": status.HTTP_401_UNAUTHORIZED,
    "client_blocked": status.HTTP_403_FORBIDDEN,
    "client_revoked": status.HTTP_403_FORBIDDEN,
    "recovery_mode": status.HTTP_503_SERVICE_UNAVAILABLE,
}


class ServiceError(Exception):
    """Базовое исключение сервиса авторизации с кодом ошибки для ответа API."""

    def __init__(self, code: str, status_code: int, details: dict | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.status_code = status_code
        self.details = details or {}


def register_error_handlers(app: FastAPI) -> None:
    """Единый формат ошибок API без утечки секретов и паролей в ответы и логи."""

    @app.exception_handler(ServiceError)
    def service_error(request: Request, error: ServiceError) -> JSONResponse:
        return JSONResponse({"code": error.code} | error.details, error.status_code)

    @app.exception_handler(AdminInvalidCredentialsError)
    def admin_invalid_credentials(
        request: Request, error: AdminInvalidCredentialsError
    ) -> JSONResponse:
        return JSONResponse({"code": "invalid_credentials"}, status.HTTP_401_UNAUTHORIZED)

    @app.exception_handler(TokenRejectedError)
    def token_rejected(request: Request, error: TokenRejectedError) -> JSONResponse:
        status_code = _TOKEN_REJECTION_STATUS.get(error.code, status.HTTP_401_UNAUTHORIZED)
        return JSONResponse({"code": error.code} | error.details, status_code)

    @app.exception_handler(ApplicationNotFoundError)
    def application_not_found(
        request: Request, error: ApplicationNotFoundError
    ) -> JSONResponse:
        return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

    @app.exception_handler(ClientNotFoundError)
    def client_not_found(request: Request, error: ClientNotFoundError) -> JSONResponse:
        return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

    @app.exception_handler(ApplicationNameTakenError)
    def application_name_taken(
        request: Request, error: ApplicationNameTakenError
    ) -> JSONResponse:
        logger.info("application rejected: name already taken")
        return JSONResponse({"code": "name_taken"}, status.HTTP_409_CONFLICT)

    @app.exception_handler(ApplicationStateConflictError)
    def application_state_conflict(
        request: Request, error: ApplicationStateConflictError
    ) -> JSONResponse:
        return JSONResponse(
            {"code": "invalid_state", "state": error.actual_state},
            status.HTTP_409_CONFLICT,
        )

    @app.exception_handler(ClientStateConflictError)
    def client_state_conflict(request: Request, error: ClientStateConflictError) -> JSONResponse:
        return JSONResponse(
            {"code": "invalid_state", "state": error.actual_state},
            status.HTTP_409_CONFLICT,
        )

    # Недоступность PostgreSQL — отдельный статус и код, не пересекающиеся с ошибками запроса.
    @app.exception_handler(DatabaseUnavailableError)
    def database_unavailable(
        request: Request, error: DatabaseUnavailableError
    ) -> JSONResponse:
        logger.error("PostgreSQL is unavailable", exc_info=error)
        return JSONResponse({"code": "database_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE)

    @app.exception_handler(RequestValidationError)
    def invalid_request(request: Request, error: RequestValidationError) -> JSONResponse:
        # Присланное значение не пишется ни в лог, ни в ответ: в теле бывают секреты и пароли.
        errors = [
            {key: item[key] for key in ("type", "loc", "msg")}
            for item in error.errors()
        ]
        logger.info(
            "request rejected by validation",
            extra={
                "client_id": request.headers.get("x-client-id"),
                "errors": [{"loc": item["loc"], "msg": item["msg"]} for item in errors],
            },
        )
        return JSONResponse({"detail": errors}, status.HTTP_422_UNPROCESSABLE_CONTENT)
