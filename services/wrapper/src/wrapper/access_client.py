"""Сообщение сервису доступа к файлам о результате передачи файла.

Контракт принимает сервис доступа к файлам, а задает обертка: она реализована первой. Путь и
поля описаны в `README.md`, раздел «Сообщение о результате передачи».
"""

import logging
from abc import ABC, abstractmethod
from enum import StrEnum
from uuid import UUID

import httpx2 as httpx

logger = logging.getLogger(__name__)


class TransferAction(StrEnum):
    UPLOAD = "upload"  # скачивание добавит шаг 3.2


class TransferResult(StrEnum):
    COMPLETED = "completed"
    ABORTED = "aborted"


class AbortReason(StrEnum):
    TOO_LONG = "too_long"
    TOO_SHORT = "too_short"
    HASH_MISMATCH = "hash_mismatch"
    DISCONNECTED = "disconnected"
    STORAGE_FAILED = "storage_failed"


class TransferReporter(ABC):
    """Отправитель результата передачи сервису доступа к файлам."""

    @abstractmethod
    async def report(
        self,
        operation_id: UUID,
        action: TransferAction,
        result: TransferResult,
        reason: AbortReason | None = None,
    ) -> None:
        """Сообщить результат. Не бросает исключений: если сообщение не дошло, операцию из
        `uploading` выведет периодическая задача сервиса доступа по крайнему сроку."""

    @abstractmethod
    async def close(self) -> None:
        """Освободить соединения. Вызывается при остановке сервиса."""


class HttpTransferReporter(TransferReporter):
    def __init__(self, client: httpx.AsyncClient) -> None:
        # Адрес сервиса доступа задан в base_url клиента.
        self._client = client

    async def report(
        self,
        operation_id: UUID,
        action: TransferAction,
        result: TransferResult,
        reason: AbortReason | None = None,
    ) -> None:
        body = {"action": action, "result": result, "reason": reason}
        try:
            response = await self._client.post(f"/transfers/{operation_id}/result", json=body)
            response.raise_for_status()
        except httpx.HTTPError as error:
            # shortcut: одна попытка без повторов. Потерянный результат успешной загрузки
            # откатит операцию по крайнему сроку; повторы добавить, если это станет заметно.
            logger.warning(
                "transfer result not delivered to access",
                extra={"operation_id": operation_id, "result": result, "error": str(error)},
            )
            return
        logger.info(
            "transfer result delivered to access",
            extra={"operation_id": operation_id, "result": result},
        )

    async def close(self) -> None:
        await self._client.aclose()
