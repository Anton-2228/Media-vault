import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from auth.database.errors import (
    ApplicationNameTakenError,
    ApplicationNotFoundError,
    ApplicationStateConflictError,
    DatabaseUnavailableError,
)

logger = logging.getLogger(__name__)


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

    @app.exception_handler(ApplicationNotFoundError)
    def application_not_found(
        request: Request, error: ApplicationNotFoundError
    ) -> JSONResponse:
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
