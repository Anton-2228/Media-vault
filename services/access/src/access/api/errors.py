import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from access.operations import RejectedError
from access.wrapper_client import OperationNotFoundError, WrapperUnavailableError

logger = logging.getLogger(__name__)

# Остальные отказы — 409: условие на состояние базы знаний не выполнено.
_REJECTION_STATUS = {
    "forbidden": status.HTTP_403_FORBIDDEN,
    "file_too_large": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "source_not_found": status.HTTP_404_NOT_FOUND,
    "files_not_found": status.HTTP_404_NOT_FOUND,
    "system_initializing": status.HTTP_503_SERVICE_UNAVAILABLE,
    # Проверка одноразового токена: gateway возвращает этот ответ сервису-пользователю.
    "token_invalid": status.HTTP_401_UNAUTHORIZED,
    "length_required": status.HTTP_411_LENGTH_REQUIRED,
    "content_too_large": status.HTTP_413_CONTENT_TOO_LARGE,
    # «Файл удален». «Файл изменяется» (`file_locked`) — 409, как остальные.
    "file_not_found": status.HTTP_404_NOT_FOUND,
    "transfer_limit_reached": status.HTTP_429_TOO_MANY_REQUESTS,
}


def register_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(RejectedError)
    async def rejected(request: Request, error: RejectedError) -> JSONResponse:
        return JSONResponse(
            {"code": error.code} | error.details,
            _REJECTION_STATUS.get(error.code, status.HTTP_409_CONFLICT),
        )

    @app.exception_handler(OperationNotFoundError)
    async def not_found(request: Request, error: OperationNotFoundError) -> JSONResponse:
        return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

    # Действие не выполнено, сервис-пользователь повторит его позже.
    @app.exception_handler(WrapperUnavailableError)
    async def unavailable(request: Request, error: WrapperUnavailableError) -> JSONResponse:
        logger.error(
            "knowledge base is unavailable",
            extra={"client_id": request.headers.get("x-client-id"), "error": str(error)},
        )
        return JSONResponse({"code": "storage_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, error: RequestValidationError) -> JSONResponse:
        # Только место и текст ошибки: значение может оказаться метаинформацией размером в 1 МБ.
        logger.info(
            "request rejected by validation",
            extra={
                "client_id": request.headers.get("x-client-id"),
                "errors": [{"loc": item["loc"], "msg": item["msg"]} for item in error.errors()],
            },
        )
        # Присланное значение не повторяется: NaN и одиночный суррогат в json-ответ не кодируются.
        detail = [{key: item[key] for key in ("type", "loc", "msg")} for item in error.errors()]
        return JSONResponse({"detail": detail}, status.HTTP_422_UNPROCESSABLE_CONTENT)
