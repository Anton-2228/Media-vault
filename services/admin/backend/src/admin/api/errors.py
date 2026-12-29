import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from admin.auth_client import (
    AuthInvalidCredentialsError,
    AuthNotFoundError,
    AuthStateConflictError,
    AuthUnavailableError,
    AuthValidationError,
)
from admin.rate_limit import LoginBlockedError
from admin.sessions import InvalidSessionError

logger = logging.getLogger(__name__)


class ServiceError(Exception):
    """Базовое исключение сервиса администрирования с кодом ошибки для ответа API."""

    def __init__(self, code: str, status_code: int, details: dict | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.status_code = status_code
        self.details = details or {}


def register_error_handlers(app: FastAPI) -> None:
    """Единый формат ошибок API без утечки паролей и секретов в ответы и логи."""

    @app.exception_handler(ServiceError)
    def service_error(request: Request, error: ServiceError) -> JSONResponse:
        return JSONResponse({"code": error.code} | error.details, error.status_code)

    @app.exception_handler(InvalidSessionError)
    def invalid_session(request: Request, error: InvalidSessionError) -> JSONResponse:
        return JSONResponse({"code": "unauthorized"}, status.HTTP_401_UNAUTHORIZED)

    @app.exception_handler(AuthInvalidCredentialsError)
    def invalid_credentials(request: Request, error: AuthInvalidCredentialsError) -> JSONResponse:
        return JSONResponse({"code": "invalid_credentials"}, status.HTTP_401_UNAUTHORIZED)

    @app.exception_handler(LoginBlockedError)
    def login_blocked(request: Request, error: LoginBlockedError) -> JSONResponse:
        return JSONResponse(
            {"code": "too_many_login_attempts", "retry_after": error.retry_after},
            status.HTTP_429_TOO_MANY_REQUESTS,
            headers={"Retry-After": str(error.retry_after)},
        )

    @app.exception_handler(AuthNotFoundError)
    def auth_not_found(request: Request, error: AuthNotFoundError) -> JSONResponse:
        return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

    @app.exception_handler(AuthStateConflictError)
    def auth_state_conflict(request: Request, error: AuthStateConflictError) -> JSONResponse:
        payload: dict[str, object] = {"code": "invalid_state"}
        if error.actual_state is not None:
            payload["state"] = error.actual_state
        return JSONResponse(payload, status.HTTP_409_CONFLICT)

    @app.exception_handler(AuthValidationError)
    def auth_validation(request: Request, error: AuthValidationError) -> JSONResponse:
        return JSONResponse({"detail": error.detail}, status.HTTP_422_UNPROCESSABLE_CONTENT)

    @app.exception_handler(AuthUnavailableError)
    def auth_unavailable(request: Request, error: AuthUnavailableError) -> JSONResponse:
        logger.error("auth service is unavailable", extra={"path": request.url.path})
        return JSONResponse({"code": "auth_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE)

    @app.exception_handler(RequestValidationError)
    def invalid_request(request: Request, error: RequestValidationError) -> JSONResponse:
        # Присланное значение не пишется ни в лог, ни в ответ: в теле бывают пароли и секреты.
        errors = [{key: item[key] for key in ("type", "loc", "msg")} for item in error.errors()]
        logger.info(
            "request rejected by validation",
            extra={
                "path": request.url.path,
                "errors": [{"loc": item["loc"], "msg": item["msg"]} for item in errors],
            },
        )
        return JSONResponse({"detail": errors}, status.HTTP_422_UNPROCESSABLE_CONTENT)
