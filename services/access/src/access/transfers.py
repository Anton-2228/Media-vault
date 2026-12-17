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
    Operation,
    OperationState,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)


class TransfersService:
    def __init__(
        self,
        wrapper: WrapperClient,
        signer: TokenSigner,
        owner: OwnerActions,
        *,
        max_file_size: int,
        max_transfer_duration: timedelta,
    ) -> None:
        self._wrapper = wrapper
        self._signer = signer
        self._owner = owner
        self._max_file_size = max_file_size
        self._max_transfer_duration = max_transfer_duration

    def start_upload(self, token: str | None, content_length: int | None) -> Operation:
        """Проверить токен загрузки и перевести его операцию в `uploading`. Ответ — операция,
        из которой gateway получит параметры передачи."""
        # Подпись сверяется до всего остального: выдуманная строка не доходит до базы знаний.
        if token is None or not self._signer.verify(token):
            if token is not None:
                TOKENS_BAD_SIGNATURE.inc()
            logger.warning("one-time token rejected by signature")
            raise RejectedError("token_invalid")
        # Размер проверяется до примитива 4: отклоненный запрос токен не расходует.
        if content_length is None:
            raise RejectedError("length_required")
        if content_length > self._max_file_size:
            logger.warning("upload larger than allowed", extra={"content_length": content_length})
            raise RejectedError("content_too_large")

        try:
            operation = self._wrapper.start_upload(
                token, datetime.now(UTC) + self._max_transfer_duration
            )
        except WrapperRefusedError as refusal:
            # Токен уже использован, заменен, аннулирован, или его операция не ждет загрузку.
            operation_id = refusal.operation.id if refusal.operation else None
            logger.warning(
                "one-time token refused by the knowledge base",
                extra={"operation_id": operation_id, "reason": refusal.reason},
            )
            raise RejectedError("token_invalid") from refusal
        logger.info(
            "upload token accepted, operation is uploading",
            extra={"operation_id": operation.id, "client_id": operation.client_id},
        )
        return operation

    def record_result(
        self, operation_id: UUID, action: str, result: TransferResult, reason: str | None
    ) -> None:
        """Записать результат передачи шагом и вывести операцию из `uploading`. Повтор того
        же сообщения ничего не меняет."""
        operation = self._wrapper.get_operation(operation_id)
        context = {"operation_id": operation_id, "client_id": operation.client_id}
        if operation.state != OperationState.UPLOADING:
            # Повтор сообщения или передача, операцию которой уже вывел крайний срок.
            logger.warning("stale transfer result", extra=context | {"state": operation.state})
            return

        self._owner.finish_transfer(operation, action, result, reason)
