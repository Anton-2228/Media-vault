import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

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
