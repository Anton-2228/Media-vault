"""Передачи файлов: проверка одноразового токена для gateway и результат передачи от обертки.

Состояние «загружается» принадлежит сервису доступа: в него операцию переводит проверка токена,
а выводит сообщение обертки о результате передачи (раздел «ОПЕРАЦИИ» спецификации,
состояния 2 и 3).
"""

import logging
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from uuid import UUID, uuid5

from access.kafka import KafkaSendError, Producer
from access.metrics import TOKENS_BAD_SIGNATURE
from access.operations import RejectedError
from access.tokens import TokenSigner
from access.wrapper_client import (
    Operation,
    OperationState,
    Step,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)

JOB_FORMAT_VERSION = 1
# Значение `type` в данных шага, которым записан результат передачи.
TRANSFER_STEP = "transfer_result"


class TransferResult(StrEnum):
    COMPLETED = "completed"
    ABORTED = "aborted"


class TransfersService:
    def __init__(
        self,
        wrapper: WrapperClient,
        signer: TokenSigner,
        producer: Producer,
        *,
        jobs_topic: str,
        max_file_size: int,
        max_transfer_duration: timedelta,
    ) -> None:
        self._wrapper = wrapper
        self._signer = signer
        self._producer = producer
        self._jobs_topic = jobs_topic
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

        try:
            step = self._record_step(operation, action, result, reason)
            # Записанный шаг — истина: результат из повтора сообщения его не меняет.
            completed = step.data["result"] == TransferResult.COMPLETED
            new_state = OperationState.PROCESSING if completed else OperationState.ROLLING_BACK
            operation = self._wrapper.transition(operation, new_state)
        except WrapperRefusedError as refusal:
            # Операцию вывел одновременный повтор сообщения или периодическая задача.
            logger.info(
                "operation left uploading concurrently", extra=context | {"reason": refusal.reason}
            )
            return
        logger.info(
            "transfer result recorded",
            extra=context | {"result": step.data["result"], "to_state": new_state},
        )
        if completed:
            self._send_job(operation)

    def _record_step(
        self, operation: Operation, action: str, result: TransferResult, reason: str | None
    ) -> Step:
        steps = self._wrapper.list_steps(operation.id)
        recorded = next((step for step in steps if step.data.get("type") == TRANSFER_STEP), None)
        if recorded is not None:
            return recorded
        # Id шага выводится из id операции: одновременный повтор получит тот же шаг.
        return self._wrapper.add_step(
            operation.id,
            step_id=uuid5(operation.id, TRANSFER_STEP),
            number=len(steps) + 1,
            expected_state=OperationState.UPLOADING,
            data={"type": TRANSFER_STEP, "action": action, "result": result, "reason": reason},
        )

    def _send_job(self, operation: Operation) -> None:
        job = {
            "format_version": JOB_FORMAT_VERSION,
            "operation_id": str(operation.id),
            "state": operation.state,
        }
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        try:
            self._producer.send(self._jobs_topic, operation.id, job)
        except KafkaSendError as error:
            # shortcut: операция остается в «в обработке» без задания, пока повторную отправку
            # по времени в состоянии не добавит периодическая задача шага 2.4.
            logger.error("job not sent to kafka", extra=context | {"error": str(error)})
            return
        logger.info("job sent", extra=context | {"state": operation.state})
