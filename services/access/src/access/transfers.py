"""Передачи файлов: проверка одноразового токена для gateway и результат передачи от обертки.

Состояние «загружается» принадлежит сервису доступа: в него операцию переводит проверка токена,
а выводит сообщение обертки о результате передачи (раздел «ОПЕРАЦИИ» спецификации,
состояния 2 и 3).
"""

import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID

from access.metrics import TOKENS_BAD_SIGNATURE
from access.operations import RejectedError
from access.owner import OwnerActions, TransferResult
from access.tokens import TokenSigner
from access.wrapper_client import (
    DownloadStart,
    Operation,
    OperationState,
    OperationType,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)

# Отказы примитива 12, которые сервис-пользователь должен отличать от негодного токена: «файл
# удален», «файл изменяется» (токен пройдет после снятия блокировки) и предел передач.
_DOWNLOAD_REFUSALS = {"file_not_found", "file_locked", "transfer_limit_reached"}


class TransfersService:
    def __init__(
        self,
        wrapper: WrapperClient,
        signer: TokenSigner,
        owner: OwnerActions,
        *,
        max_file_size: int,
        max_transfer_duration: timedelta,
        max_transfers: int,
    ) -> None:
        self._wrapper = wrapper
        self._signer = signer
        self._owner = owner
        self._max_file_size = max_file_size
        self._max_transfer_duration = max_transfer_duration
        self._max_transfers = max_transfers

    def _verify(self, token: str | None) -> str:
        """Сверить подпись до всего остального: выдуманная строка не доходит до базы знаний."""
        if token is None or not self._signer.verify(token):
            if token is not None:
                TOKENS_BAD_SIGNATURE.inc()
            logger.warning("one-time token rejected by signature")
            raise RejectedError("token_invalid")
        return token

    def start_upload(self, token: str | None, content_length: int | None) -> Operation:
        """Проверить токен загрузки и перевести его операцию в `uploading`. Ответ — операция,
        из которой gateway получит параметры передачи."""
        token = self._verify(token)
        # Размер проверяется до примитива 4: отклоненный запрос токен не расходует.
        if content_length is None:
            raise RejectedError("length_required")
        if content_length > self._max_file_size:
            logger.warning("upload larger than allowed", extra={"content_length": content_length})
            raise RejectedError("content_too_large")

        try:
            operation = self._wrapper.start_upload(
                token, datetime.now(UTC) + self._max_transfer_duration, self._max_transfers
            )
        except WrapperRefusedError as refusal:
            # Кроме предела: токен уже использован, заменен, аннулирован, или его операция не
            # ждет загрузку.
            raise _refused(refusal, {"transfer_limit_reached"}) from refusal
        logger.info(
            "upload token accepted, operation is uploading",
            extra={"operation_id": operation.id, "client_id": operation.client_id},
        )
        return operation

    def start_download(self, token: str | None) -> DownloadStart:
        """Израсходовать токен скачивания. Операция остается в `created`, ответ — путь файла,
        который gateway передаст обертке."""
        token = self._verify(token)
        try:
            started = self._wrapper.start_download(token, self._max_transfers)
        except WrapperRefusedError as refusal:
            raise _refused(refusal, _DOWNLOAD_REFUSALS) from refusal
        logger.info(
            "download token accepted",
            extra={
                "operation_id": started.operation.id,
                "client_id": started.operation.client_id,
                "file_id": started.file_id,
            },
        )
        return started

    def record_result(
        self,
        operation_id: UUID,
        action: str,
        result: TransferResult,
        reason: str | None,
        file_id: UUID | None = None,
    ) -> None:
        """Записать результат передачи шагом: загрузку вывести из `uploading`, скачивание
        завершить, когда есть результаты по всем файлам. Повтор того же сообщения ничего не
        меняет."""
        operation = self._wrapper.get_operation(operation_id)
        if operation.type == OperationType.DOWNLOAD:
            self._owner.finish_download_transfer(operation, file_id, result, reason)
            return
        context = {"operation_id": operation_id, "client_id": operation.client_id}
        if operation.state != OperationState.UPLOADING:
            # Повтор сообщения или передача, операцию которой уже вывел крайний срок.
            logger.warning("stale transfer result", extra=context | {"state": operation.state})
            return

        self._owner.finish_transfer(operation, action, result, reason)


def _refused(refusal: WrapperRefusedError, passed_on: set[str]) -> RejectedError:
    """Отказ примитива проверки токена: причины из `passed_on` сервис-пользователь видит как
    есть, остальные — негодный токен. Токен не израсходован."""
    operation = refusal.operation
    logger.warning(
        "one-time token refused by the knowledge base",
        extra={
            "operation_id": operation.id if operation else None,
            "client_id": operation.client_id if operation else None,
            "reason": refusal.reason,
        },
    )
    return RejectedError(refusal.reason if refusal.reason in passed_on else "token_invalid")
