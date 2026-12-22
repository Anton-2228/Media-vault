"""Прием и отдача файла по заголовкам gateway (разделы «ОТПРАВКА ФАЙЛОВ», пункт 6, и
«ПОЛУЧЕНИЕ ФАЙЛОВ», схема запроса файла, спецификации).

Путь, id операции и остальные параметры передачи берутся только из заголовков, которые gateway
поставил по ответу сервиса доступа на проверку одноразового токена.
"""

import asyncio
import hashlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect
from starlette.types import Receive, Scope, Send

from wrapper.access_client import AbortReason, TransferAction, TransferReporter, TransferResult
from wrapper.api.dependencies import DatabaseDependency, ReporterDependency, StorageDependency
from wrapper.api.schemas import DownloadHeaders, UploadHeaders
from wrapper.database.errors import DatabaseUnavailableError
from wrapper.database.interface import Database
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
        await _report(reporter, TransferAction.UPLOAD, operation_id, body.received, error.reason)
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
        await _report(
            reporter, TransferAction.UPLOAD, operation_id, body.received, AbortReason.STORAGE_FAILED
        )
        raise
    await _report(reporter, TransferAction.UPLOAD, operation_id, body.received, None)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


class Download:
    """Отдача одного файла скачивания: сколько отдано и чем закончилось."""

    def __init__(
        self, headers: DownloadHeaders, database: Database, reporter: TransferReporter
    ) -> None:
        self._operation_id = headers.x_operation_id
        self._file_id = headers.x_transfer_file_id
        self._database = database
        self._reporter = reporter
        self.sent = 0
        # Пока поток не дошел до конца, передача оборвана получателем.
        self.reason: AbortReason | None = AbortReason.DISCONNECTED

    async def chunks(self, stream: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
        try:
            async for chunk in stream:
                yield chunk
                self.sent += len(chunk)
        except Exception:
            # Отмена из-за обрыва сюда не попадает: она не наследует Exception.
            self.reason = AbortReason.STORAGE_FAILED
            raise
        self.reason = None

    async def finish(self) -> None:
        """Отметить конец передачи и сообщить результат сервису доступа."""
        try:
            await self._database.finish_download(self._operation_id, self._file_id)
        except DatabaseUnavailableError:
            # Место в пределе передач освободит завершение операции.
            logger.warning(
                "end of download not recorded",
                extra={"operation_id": self._operation_id, "file_id": self._file_id},
            )
        await _report(
            self._reporter,
            TransferAction.DOWNLOAD,
            self._operation_id,
            self.sent,
            self.reason,
            self._file_id,
        )


class _FinishingResponse(StreamingResponse):
    """Поток, после которого вызывается `finish`, чем бы он ни кончился. При обрыве Starlette
    отменяет отправку без исключения наружу, а генератор остается незакрытым до сборки мусора,
    поэтому завершать передачу в его `finally` нельзя."""

    def __init__(
        self, content: AsyncIterator[bytes], finish: Callable[[], Awaitable[None]]
    ) -> None:
        super().__init__(content, media_type="application/octet-stream")
        self._finish = finish

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            await self._finish()


@router.get("/transfers/download")
async def download(
    headers: Annotated[DownloadHeaders, Header()],
    database: DatabaseDependency,
    storage: StorageDependency,
    reporter: ReporterDependency,
) -> Response:
    transfer = Download(headers, database, reporter)
    try:
        stream = await storage.read(headers.x_transfer_path)
    except Exception:
        # Файла нет по пути из индекса или хранилище недоступно: ответ дадут общие обработчики.
        transfer.reason = AbortReason.STORAGE_FAILED
        await transfer.finish()
        raise
    return _FinishingResponse(transfer.chunks(stream), transfer.finish)


async def _report(
    reporter: TransferReporter,
    action: TransferAction,
    operation_id: UUID,
    size: int,
    reason: AbortReason | None,
    file_id: UUID | None = None,
) -> None:
    result = TransferResult.COMPLETED if reason is None else TransferResult.ABORTED
    TRANSFERS.labels(action, result).inc()
    TRANSFER_BYTES.labels(action).inc(size)
    context = {"operation_id": operation_id, "action": action, "file_id": file_id, "size": size}
    if reason is None:
        logger.info("transfer completed", extra=context)
    else:
        # Оборванная загрузка временного файла не оставляет: запись атомарна.
        logger.warning("transfer aborted", extra=context | {"reason": reason})
    await reporter.report(operation_id, action, result, reason, file_id)
