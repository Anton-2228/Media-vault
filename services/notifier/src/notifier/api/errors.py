import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from notifier.database.errors import DatabaseUnavailableError, NotificationNotFoundError
from notifier.signals import SignalPublishError

logger = logging.getLogger(__name__)


class ServiceError(Exception):
    """Базовое исключение сервиса-нотифайера с кодом ошибки для ответа API."""

    def __init__(self, code: str, status_code: int, details: dict | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.status_code = status_code
        self.details = details or {}


def register_error_handlers(app: FastAPI) -> None:
    """Регистрирует единый формат ошибок API без вывода присланных значений в ответы и логи."""

    @app.exception_handler(ServiceError)
    async def service_error(request: Request, error: ServiceError) -> JSONResponse:
        return JSONResponse({"code": error.code} | error.details, error.status_code)

    @app.exception_handler(NotificationNotFoundError)
    async def notification_not_found(
        request: Request, error: NotificationNotFoundError
    ) -> JSONResponse:
        return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

    # Недоступность PostgreSQL — отдельный статус и код, не пересекающиеся с ошибками запроса.
    @app.exception_handler(DatabaseUnavailableError)
    async def database_unavailable(
        request: Request, error: DatabaseUnavailableError
    ) -> JSONResponse:
        extra: dict[str, object] = {}
        client_id = request.headers.get("x-client-id")
        if client_id is not None:
            extra["client_id"] = client_id
        logger.error("PostgreSQL is unavailable", exc_info=error, extra=extra)
        return JSONResponse({"code": "database_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE)

    @app.exception_handler(SignalPublishError)
    async def signal_channel_unavailable(
        request: Request, error: SignalPublishError
    ) -> JSONResponse:
        return JSONResponse(
            {"code": "signal_channel_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE
        )

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, error: RequestValidationError) -> JSONResponse:
        # Присланное значение не пишется ни в лог, ни в ответ: в теле бывают чувствительные данные
        # или значения, которые нельзя без потерь повторить в json.
        errors = [{key: item[key] for key in ("type", "loc", "msg")} for item in error.errors()]
        extra: dict[str, object] = {
            "path": request.url.path,
            "errors": [{"loc": item["loc"], "msg": item["msg"]} for item in errors],
        }
        client_id = request.headers.get("x-client-id")
        if client_id is not None:
            extra["client_id"] = client_id
        logger.info("request rejected by validation", extra=extra)
        return JSONResponse({"detail": errors}, status.HTTP_422_UNPROCESSABLE_CONTENT)
