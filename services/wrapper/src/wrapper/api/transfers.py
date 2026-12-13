"""Прием файла по заголовкам gateway (раздел «ОТПРАВКА ФАЙЛОВ», пункт 6 спецификации).

Путь, id операции, заявленные размер и хеш берутся только из заголовков, которые gateway
поставил по ответу сервиса доступа на проверку одноразового токена. Отдачу файла добавит
шаг 3.2.
"""

import asyncio
import hashlib
import logging
from collections.abc import AsyncIterator
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, Request, Response, status
from fastapi.responses import JSONResponse
from starlette.requests import ClientDisconnect

from wrapper.access_client import AbortReason, TransferAction, TransferReporter, TransferResult
from wrapper.api.dependencies import ReporterDependency, StorageDependency
from wrapper.api.schemas import UploadHeaders
from wrapper.metrics import TRANSFER_BYTES, TRANSFERS

logger = logging.getLogger(__name__)
router = APIRouter()


class TransferAbortedError(Exception):
    def __init__(self, reason: AbortReason) -> None:
        super().__init__(reason)
        self.reason = reason


class CheckedBody:
    """Тело запроса потоком: размер и SHA-256 считаются по ходу записи.

    Расхождение с заявленными значениями бросает исключение из потока, а оно отменяет запись в
    хранилище: по пути не остается ни файла, ни его части.
    """

    def __init__(self, request: Request, size: int, sha256: str) -> None:
        self._request = request
        self._size = size
        self._sha256 = sha256.lower()
        self.received = 0

    async def chunks(self) -> AsyncIterator[bytes]:
        digest = hashlib.sha256()
        try:
            async for chunk in self._request.stream():
                self.received += len(chunk)
                # Сверх заявленного не читается ни байта: соединение разрывается сразу.
                if self.received > self._size:
                    raise TransferAbortedError(AbortReason.TOO_LONG)
                await asyncio.to_thread(digest.update, chunk)
                yield chunk
        except ClientDisconnect as error:
            raise TransferAbortedError(AbortReason.DISCONNECTED) from error
        if self.received < self._size:
            raise TransferAbortedError(AbortReason.TOO_SHORT)
        if digest.hexdigest() != self._sha256:
            raise TransferAbortedError(AbortReason.HASH_MISMATCH)


@router.put("/transfers/upload", status_code=status.HTTP_204_NO_CONTENT)
async def upload(
    request: Request,
    headers: Annotated[UploadHeaders, Header()],
    storage: StorageDependency,
    reporter: ReporterDependency,
) -> Response:
    operation_id = headers.x_operation_id
    body = CheckedBody(request, headers.x_transfer_size, headers.x_transfer_sha256)
    try:
        await storage.write(headers.x_transfer_path, body.chunks())
    except TransferAbortedError as error:
        await _finish(reporter, operation_id, body.received, error.reason)
        code = (
            status.HTTP_413_CONTENT_TOO_LARGE
            if error.reason == AbortReason.TOO_LONG
            else status.HTTP_400_BAD_REQUEST
        )
        # Остаток тела не читается, поэтому соединение закрывается после ответа.
        return JSONResponse(
            {"code": "transfer_aborted", "reason": error.reason},
            code,
            headers={"Connection": "close"},
        )
    except Exception:
        # Запись не удалась (хранилище недоступно, отказало): файла по пути нет. Ответ дадут
        # общие обработчики ошибок.
        await _finish(reporter, operation_id, body.received, AbortReason.STORAGE_FAILED)
        raise
    await _finish(reporter, operation_id, body.received, None)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


async def _finish(
    reporter: TransferReporter, operation_id: UUID, received: int, reason: AbortReason | None
) -> None:
    result = TransferResult.COMPLETED if reason is None else TransferResult.ABORTED
    TRANSFERS.labels(TransferAction.UPLOAD, result).inc()
    TRANSFER_BYTES.labels(TransferAction.UPLOAD).inc(received)
    if reason is None:
        logger.info("file received", extra={"operation_id": operation_id, "size": received})
    else:
        logger.warning(
            "upload aborted, temporary file not kept",
            extra={"operation_id": operation_id, "reason": reason, "received": received},
        )
    await reporter.report(operation_id, TransferAction.UPLOAD, result, reason)
