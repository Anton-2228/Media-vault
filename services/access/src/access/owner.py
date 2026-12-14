"""Действия владельца операции по результатам заданий сервиса обработки файлов.

Состояния «обработана», «ошибка обработки» и «шаги откачены» принадлежат сервису доступа (раздел
«ОПЕРАЦИИ» спецификации, состояния 5, 6 и 8). Действие принимает операцию, прочитанную из базы
знаний, а не сообщение кафки: то же действие выполнит периодическая задача, если результат не
дошел (подшаг 2.4в). Каждый переход — compare-and-set, поэтому из двух одновременных вызовов
переводит операцию только один.
"""

import json
import logging

from access.kafka import KafkaSendError, Producer
from access.wrapper_client import (
    Operation,
    OperationState,
    OperationType,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)

JOB_FORMAT_VERSION = 1
EVENT_FORMAT_VERSION = 1

# Тип изменения в событии по типу операции: те же значения, что `change_type` в истории json.
_CHANGE_TYPES = {OperationType.UPLOAD: "added"}


class OwnerActions:
    def __init__(
        self, wrapper: WrapperClient, producer: Producer, *, jobs_topic: str, events_topic: str
    ) -> None:
        self._wrapper = wrapper
        self._producer = producer
        self._jobs_topic = jobs_topic
        self._events_topic = events_topic

    def act(self, operation: Operation) -> None:
        """Действие владельца для операции в `processed`, `processing_failed` или
        `steps_rolled_back`. Отказ примитива значит, что операцию уже перевел кто-то другой, и
        действие прекращается. `KafkaSendError` и `WrapperUnavailableError` выходят наружу:
        действие не доведено, его повторяют."""
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        try:
            match operation.state:
                case OperationState.PROCESSED:
                    self._complete(operation)
                case OperationState.PROCESSING_FAILED:
                    self.roll_back(operation)
                case OperationState.STEPS_ROLLED_BACK:
                    operation = self._wrapper.roll_back(operation)
                    logger.info("operation rolled back, names and locks released", extra=context)
                case _:
                    raise ValueError(f"no owner action in state {operation.state}")
        except WrapperRefusedError as refusal:
            logger.info(
                "operation moved on concurrently", extra=context | {"reason": refusal.reason}
            )

    def roll_back(self, operation: Operation) -> None:
        """Решение об откате: перевод в `rolling_back` и задание на откат."""
        operation = self._wrapper.transition(operation, OperationState.ROLLING_BACK)
        logger.warning(
            "operation is rolled back",
            extra={"operation_id": operation.id, "client_id": operation.client_id},
        )
        self.send_job(operation)

    def _complete(self, operation: Operation) -> None:
        """Строго по порядку: событие с подтверждением кафки, перевод в `completed`, задание на
        очистку корзины. Упав до перевода, сервис опубликует событие повторно, а не потеряет."""
        params = operation.params
        metadata_path = "/".join(["metadata", *params["source"], f"{params['stored_name']}.json"])
        event = {
            "format_version": EVENT_FORMAT_VERSION,
            "change_type": _CHANGE_TYPES[operation.type],
            "file_id": params["file_id"],
            "operation_id": str(operation.id),
            "client_id": str(operation.client_id),
            "client_name": operation.client_name,
            "metadata": json.loads(self._wrapper.read(metadata_path)),
        }
        self._producer.send(self._events_topic, operation.id, event)
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        logger.info("change event published", extra=context | {"change_type": event["change_type"]})
        operation = self._wrapper.complete(operation)
        logger.info("operation completed, names and locks released", extra=context)
        self.send_job(operation)

    def send_job(self, operation: Operation) -> None:
        """Задание сервису обработки файлов по состоянию операции: обработка, откат или очистка
        корзины. Переход уже сделан, поэтому повтор результата его не отправит."""
        job = {
            "format_version": JOB_FORMAT_VERSION,
            "operation_id": str(operation.id),
            "state": operation.state,
        }
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        try:
            self._producer.send(self._jobs_topic, operation.id, job)
        except KafkaSendError as error:
            # shortcut: операция остается в своем состоянии без задания, пока повторную
            # отправку по времени в состоянии не добавит периодическая задача подшага 2.4в.
            logger.error("job not sent to kafka", extra=context | {"error": str(error)})
            return
        logger.info("job sent", extra=context | {"state": operation.state})
