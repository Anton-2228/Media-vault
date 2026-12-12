import logging

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from wrapper.database.errors import (
    DatabaseUnavailableError,
    OperationNotFoundError,
    PrimitiveRefusedError,
)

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
        return JSONResponse(
            {"code": "refused", "reason": error.reason, "operation": operation},
            status.HTTP_409_CONFLICT,
        )

    @app.exception_handler(DatabaseUnavailableError)
    async def storage_unavailable(
        request: Request, error: DatabaseUnavailableError
    ) -> JSONResponse:
        logger.error("PostgreSQL is unavailable", exc_info=error)
        return JSONResponse({"code": "storage_unavailable"}, status.HTTP_503_SERVICE_UNAVAILABLE)
