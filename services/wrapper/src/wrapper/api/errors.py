import logging

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from wrapper.database.errors import (
    DatabaseUnavailableError,
    OperationNotFoundError,
    PrimitiveRefusedError,
)
from wrapper.storage.errors import StorageRefusedError, StorageUnavailableError

logger = logging.getLogger(__name__)


def register_error_handlers(app: FastAPI) -> None:
    """Три ответа, которые вызывающий не должен путать: не найдено, отказ, недоступность."""

    @app.exception_handler(OperationNotFoundError)
    async def not_found(request: Request, error: OperationNotFoundError) -> JSONResponse:
        return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

    @app.exception_handler(PrimitiveRefusedError)
    async def refused(request: Request, error: PrimitiveRefusedError) -> JSONResponse:
        logger.info(
            "primitive refused", extra={"operation_id": error.operation_id, "reason": error.reason}
        )
        operation = error.operation.model_dump(mode="json") if error.operation else None
        body = {"code": "refused", "reason": error.reason, "operation": operation}
        if error.conflicts is not None:
            body["conflicts"] = error.conflicts.model_dump(mode="json")
        return JSONResponse(body, status.HTTP_409_CONFLICT)

    @app.exception_handler(StorageRefusedError)
    async def storage_refused(request: Request, error: StorageRefusedError) -> JSONResponse:
        logger.info(
            "file storage refused",
            extra={"operation_id": request.path_params.get("operation_id"), "reason": error.reason},
        )
        return JSONResponse(
            {"code": "storage_refused", "reason": error.reason}, status.HTTP_409_CONFLICT
        )

    # Недоступность PostgreSQL и файлового хранилища — один ответ: вызывающий в обоих случаях
    # не выполнил действие и повторит его позже.
    @app.exception_handler(DatabaseUnavailableError)
    async def database_unavailable(
        request: Request, error: DatabaseUnavailableError
    ) -> JSONResponse:
        logger.error("PostgreSQL is unavailable", exc_info=error)
        return JSONResponse({"code": "storage_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE)

    @app.exception_handler(StorageUnavailableError)
    async def file_storage_unavailable(
        request: Request, error: StorageUnavailableError
    ) -> JSONResponse:
        logger.error(
            "file storage is unavailable",
            extra={"operation_id": request.path_params.get("operation_id")},
            exc_info=error,
        )
        return JSONResponse({"code": "storage_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE)
