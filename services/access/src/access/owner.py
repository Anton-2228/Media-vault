"""Действия владельца операции по результатам заданий сервиса обработки файлов.

Состояния «обработана», «ошибка обработки» и «шаги откачены» принадлежат сервису доступа (раздел
«ОПЕРАЦИИ» спецификации, состояния 5, 6 и 8). Действие принимает операцию, прочитанную из базы
знаний, а не сообщение кафки: то же действие выполняет периодическая задача, если результат не
дошел. Каждый переход — compare-and-set, поэтому из двух одновременных вызовов переводит
операцию только один.
"""

import json
import logging
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from uuid import UUID, uuid5

from access.kafka import KafkaSendError, Producer
from access.metrics import JOBS_RESENT, OPERATIONS_PICKED_UP, OPERATIONS_STUCK_IN_ROLLBACK
from access.settings import Settings
from access.wrapper_client import (
    IndexSearch,
    Operation,
    OperationState,
    OperationType,
    Step,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)

JOB_FORMAT_VERSION = 1
EVENT_FORMAT_VERSION = 1

# Значение `type` в данных шага, которым сервис доступа записывает результат передачи.
TRANSFER_STEP = "transfer_result"
# Шаг отказа скачивания: каких из запрошенных файлов нет в индексе.
FILES_NOT_FOUND_STEP = "files_not_found"
# Шаг сервиса обработки: присланный файл отклонен, в данных — причина.
FILE_REJECTED_STEP = "rejected"
# Шаг сервиса обработки: индексная запись. У удаления `previous` — путь json файла в корзине.
INDEX_ENTRY_STEP = "index_entry"


class TransferResult(StrEnum):
    COMPLETED = "completed"
    ABORTED = "aborted"


# Тип изменения в событии по типу операции: те же значения, что `change_type` в истории json, а
# `deleted` в истории не бывает.
_CHANGE_TYPES = {
    OperationType.UPLOAD: "added",
    OperationType.REPLACE: "replaced",
    OperationType.METADATA_CHANGE: "metadata_changed",
    OperationType.DELETE: "deleted",
}


def _undone_by_worker(step: Step) -> bool:
    """Шаг, который отменяет сервис обработки. Оборванная передача следов в хранилище не
    оставляет: обертка пишет файл атомарно."""
    data = step.data
    return not (data.get("type") == TRANSFER_STEP and data.get("result") == TransferResult.ABORTED)


def _transferred_files(steps: list[Step]) -> set[str]:
    """Файлы скачивания, по которым есть результат передачи, переданные или оборванные."""
    return {step.data["file_id"] for step in steps if step.data.get("type") == TRANSFER_STEP}


class OwnerActions:
    def __init__(
        self,
        wrapper: WrapperClient,
        producer: Producer,
        *,
        jobs_topic: str,
        events_topic: str,
        resend_delay: timedelta,
        resend_max_delay: timedelta,
        max_rollback_attempts: int,
    ) -> None:
        self._wrapper = wrapper
        self._producer = producer
        self._jobs_topic = jobs_topic
        self._events_topic = events_topic
        self._resend_delay = resend_delay
        self._resend_max_delay = resend_max_delay
        self._max_rollback_attempts = max_rollback_attempts

    @classmethod
    def from_settings(
        cls, wrapper: WrapperClient, producer: Producer, settings: Settings
    ) -> OwnerActions:
        return cls(
            wrapper,
            producer,
            jobs_topic=settings.jobs_topic,
            events_topic=settings.events_topic,
            resend_delay=timedelta(seconds=settings.resend_delay),
            resend_max_delay=timedelta(seconds=settings.resend_max_delay),
            max_rollback_attempts=settings.max_rollback_attempts,
        )

    def act(self, operation: Operation) -> None:
        """Действие по результату задания в состоянии операции. Периодическая задача вызывает
        его для `processed`, `processing_failed` и `steps_rolled_back`; результаты
        `rolling_back` и `completed` действуют только по сообщению. Отказ примитива значит, что
        операцию уже перевел кто-то другой, и действие прекращается. `KafkaSendError` и
        `WrapperUnavailableError` выходят наружу: действие не доведено, его повторяют."""
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        try:
            match operation.state:
                case OperationState.PROCESSED:
                    self._complete(operation)
                case OperationState.PROCESSING_FAILED:
                    self.roll_back(operation)
                case OperationState.STEPS_ROLLED_BACK:
                    self._release(operation)
                case OperationState.ROLLING_BACK:
                    self._count_failed_rollback(operation)
                case OperationState.COMPLETED:
                    self._wrapper.set_service_fields(operation, trash_cleaned=True)
                    logger.info("trash cleaning confirmed", extra=context)
                case _:
                    raise ValueError(f"no owner action in state {operation.state}")
        except WrapperRefusedError as refusal:
            logger.info(
                "operation moved on concurrently", extra=context | {"reason": refusal.reason}
            )

    def finish_transfer(
        self, operation: Operation, action: str, result: TransferResult, reason: str | None
    ) -> None:
        """Записать результат передачи шагом и вывести операцию из `uploading`. Повтор и
        одновременный вызов ничего не меняют."""
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        try:
            step = self._record_transfer(operation, action, result, reason)
            # Записанный шаг — истина: результат из повтора сообщения его не меняет.
            logger.info("transfer result recorded", extra=context | {"result": step.data["result"]})
            if step.data["result"] == TransferResult.COMPLETED:
                self.send_job(self._wrapper.transition(operation, OperationState.PROCESSING))
            else:
                self.roll_back(operation)
        except WrapperRefusedError as refusal:
            # Операцию вывел одновременный повтор сообщения или периодическая задача.
            logger.info(
                "operation left uploading concurrently", extra=context | {"reason": refusal.reason}
            )

    def finish_lost_transfer(self, operation: Operation) -> bool:
        """Довести загрузку, результат передачи которой не дошел: обертка сообщает его один раз.
        Файл появляется во временном хранилище целиком и только при совпавших размере и хеше,
        поэтому его наличие и есть успешный результат. Ответ — нашелся ли он; без файла передача
        еще идет или оборвана, и операция не меняется."""
        if not self._wrapper.file_exists(operation.params["temp_path"]):
            return False
        OPERATIONS_PICKED_UP.labels(operation.state).inc()
        logger.warning(
            "no transfer result from the wrapper, upload continued by its temporary file",
            extra={"operation_id": operation.id, "client_id": operation.client_id},
        )
        self.finish_transfer(operation, "upload", TransferResult.COMPLETED, None)
        return True

    def expire(self, operation: Operation) -> None:
        """Крайний срок «создана» или «загружается» прошел: откат. Загрузка, файл которой принят
        целиком, не откатывается, а продолжается: сервис-пользователь уже получил успешный ответ."""
        if operation.state == OperationState.UPLOADING and self.finish_lost_transfer(operation):
            return
        self.roll_back(operation)

    def finish_download_transfer(
        self, operation: Operation, file_id: UUID, result: TransferResult, reason: str | None
    ) -> None:
        """Записать результат передачи одного файла скачивания и завершить операцию, когда
        результаты есть по всем файлам. Оборванная передача откатом не считается: токен
        израсходован, и сервис-пользователь создает новое скачивание. Повтор и одновременный
        вызов ничего не меняют."""
        context = {
            "operation_id": operation.id,
            "client_id": operation.client_id,
            "file_id": file_id,
        }
        if operation.state != OperationState.CREATED:
            # Повтор сообщения или передача, закончившаяся после завершения по ttl токенов.
            logger.warning("stale transfer result", extra=context | {"state": operation.state})
            return
        try:
            steps = self._record_file_transfer(operation, file_id, result, reason)
            logger.info("transfer result recorded", extra=context | {"result": result})
            if set(operation.params["file_ids"]) <= _transferred_files(steps):
                self._wrapper.complete(operation)
                logger.info("download completed, every file has its result", extra=context)
        except WrapperRefusedError as refusal:
            # Операцию завершил результат другого файла или задача крайних сроков.
            logger.info(
                "operation left created concurrently", extra=context | {"reason": refusal.reason}
            )

    def expire_download(self, operation: Operation) -> None:
        """ttl токенов истек: скачивание завершается, даже если часть файлов не передана, а по
        шагам видно, какие переданы. Отказ, который не удалось перевести в «ошибка» (шаг
        `files_not_found`), переводится в «ошибка»."""
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        steps = self._wrapper.list_steps(operation.id)
        if any(step.data.get("type") == FILES_NOT_FOUND_STEP for step in steps):
            self._wrapper.transition(operation, OperationState.FAILED)
            logger.warning("rejected download failed by token ttl", extra=context)
            return
        self._wrapper.complete(operation)
        logger.info(
            "download completed by token ttl",
            extra=context
            | {
                "requested": len(operation.params["file_ids"]),
                "with_result": len(_transferred_files(steps)),
            },
        )

    def _record_file_transfer(
        self, operation: Operation, file_id: UUID, result: TransferResult, reason: str | None
    ) -> list[Step]:
        """Шаг результата передачи файла; ответ — шаги операции вместе с ним. Id шага выводится
        из id операции и файла: повтор сообщения получит тот же шаг. Результаты разных файлов
        приходят одновременно, поэтому номер, который занял другой, берется заново."""
        step_id = uuid5(operation.id, f"{TRANSFER_STEP}/{file_id}")
        data = {
            "type": TRANSFER_STEP,
            "action": "download",
            "file_id": str(file_id),
            "result": result,
            "reason": reason,
        }
        while True:
            steps = self._wrapper.list_steps(operation.id)
            if any(step.id == step_id for step in steps):
                return steps
            try:
                step = self._wrapper.add_step(
                    operation.id,
                    step_id=step_id,
                    number=len(steps) + 1,
                    expected_state=OperationState.CREATED,
                    data=data,
                )
            except WrapperRefusedError as refusal:
                # Каждый такой отказ — записанный результат другого файла, поэтому цикл конечен.
                if refusal.reason != "number_not_next":
                    raise
                continue
            return [*steps, step]

    def _record_transfer(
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

    def roll_back(self, operation: Operation) -> None:
        """Решение об откате, единое для всех причин: перевод в `rolling_back` и отмена шагов."""
        operation = self._wrapper.transition(operation, OperationState.ROLLING_BACK)
        logger.warning(
            "operation is rolled back",
            extra={"operation_id": operation.id, "client_id": operation.client_id},
        )
        if self._has_worker_steps(operation):
            self.send_job(operation)
        else:
            # Отменять сервису обработки нечего: владелец `rolling_back` — сервис доступа.
            self._release(operation)

    def resend_job(self, operation: Operation) -> None:
        """Повтор задания, результата которого нет дольше ожидаемого, или отката после ошибки
        шага. Интервал до следующей попытки удваивается с каждым повтором."""
        if operation.state == OperationState.ROLLING_BACK and not self._has_worker_steps(operation):
            # Сервис упал между решением об откате без шагов воркера и его завершением.
            self._release(operation)
            return
        operation = self._wrapper.set_service_fields(
            operation,
            resends=operation.resends + 1,
            next_attempt_at=self._next_attempt(operation.resends),
        )
        if self.send_job(operation):
            JOBS_RESENT.labels(operation.state).inc()
            logger.error(
                "job resent, no result for longer than expected",
                extra={
                    "operation_id": operation.id,
                    "client_id": operation.client_id,
                    "state": operation.state,
                    "resends": operation.resends,
                },
            )

    def send_job(self, operation: Operation) -> bool:
        """Задание сервису обработки файлов по состоянию операции: обработка, откат или очистка
        корзины. Ответ — принято ли оно кафкой; непринятое повторит задача повторной отправки."""
        job = {
            "format_version": JOB_FORMAT_VERSION,
            "operation_id": str(operation.id),
            "state": operation.state,
        }
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        try:
            self._producer.send(self._jobs_topic, operation.id, job)
        except KafkaSendError as error:
            logger.error("job not sent to kafka", extra=context | {"error": str(error)})
            return False
        logger.info("job sent", extra=context | {"state": operation.state})
        return True

    def _complete(self, operation: Operation) -> None:
        """Строго по порядку: события с подтверждением кафки, перевод в `completed`, задание на
        очистку корзины. Упав до перевода, сервис опубликует события повторно, а не потеряет."""
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        change_type = _CHANGE_TYPES[operation.type]
        for file_id, json_path in self._changed_files(operation).items():
            event = {
                "format_version": EVENT_FORMAT_VERSION,
                "change_type": change_type,
                "file_id": file_id,
                "operation_id": str(operation.id),
                "client_id": str(operation.client_id),
                "client_name": operation.client_name,
                "metadata": json.loads(self._wrapper.read(json_path)),
            }
            self._producer.send(self._events_topic, operation.id, event)
            logger.info(
                "change event published",
                extra=context | {"change_type": change_type, "file_id": file_id},
            )
        operation = self._wrapper.complete(operation)
        logger.info("operation completed, names and locks released", extra=context)
        self.send_job(operation)

    def _changed_files(self, operation: Operation) -> dict[str, str]:
        """Измененные операцией файлы и путь json каждого. Загрузка путь задала сама, удаленные json
        лежат в корзине операции, путь остальных берется из индекса: файл заблокирован до
        завершения, поэтому переместить его никто не мог."""
        params = operation.params
        if operation.type == OperationType.DELETE:
            trashed = {
                step.data["file_id"]: step.data["previous"]
                for step in self._wrapper.list_steps(operation.id)
                if step.data.get("type") == INDEX_ENTRY_STEP
            }
            # По списку из операции: файл без шага — ошибка, а не потерянное событие.
            return {file_id: trashed[file_id] for file_id in params["file_ids"]}
        if operation.type == OperationType.UPLOAD:
            name = f"{params['stored_name']}.json"
            return {params["file_id"]: "/".join(["metadata", *params["source"], name])}
        [entry] = self._wrapper.search_index(
            IndexSearch(file_ids=[params["file_id"]], limit=1)
        ).entries
        return {params["file_id"]: entry.metadata_path}

    def _release(self, operation: Operation) -> None:
        """Примитив 6: резервирования, блокировки и токены сняты, операция в `rolled_back`."""
        self._wrapper.roll_back(operation)
        logger.info(
            "operation rolled back, names and locks released",
            extra={"operation_id": operation.id, "client_id": operation.client_id},
        )

    def _count_failed_rollback(self, operation: Operation) -> None:
        """Попытка отката закончилась ошибкой шага. Пока попытки не исчерпаны, следующую
        назначает время следующей попытки, иначе операция требует вмешательства. Попытка — одно
        отправленное задание на откат: первое и по одному на повтор, а переход в `rolling_back`
        обнуляет повторы. Поэтому попыток в счете не больше, чем повторов плюс одна, и результат
        сверх этого — повторная доставка уже засчитанного."""
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        if operation.attempts > operation.resends:
            logger.info("failed rollback attempt already counted", extra=context)
            return
        attempts = operation.attempts + 1
        context["attempts"] = attempts
        if attempts >= self._max_rollback_attempts:
            self._wrapper.transition(operation, OperationState.NEEDS_INTERVENTION)
            OPERATIONS_STUCK_IN_ROLLBACK.inc()
            logger.error("rollback attempts exhausted, operation needs intervention", extra=context)
            return
        self._wrapper.set_service_fields(
            operation, attempts=attempts, next_attempt_at=self._next_attempt(operation.resends)
        )
        logger.warning("rollback attempt failed, will be retried", extra=context)

    def _has_worker_steps(self, operation: Operation) -> bool:
        return any(_undone_by_worker(step) for step in self._wrapper.list_steps(operation.id))

    def _next_attempt(self, resends: int) -> datetime:
        # Степень ограничена: после многочасового сбоя 2**resends не поместилось бы в timedelta.
        delay = min(self._resend_delay * 2 ** min(resends, 20), self._resend_max_delay)
        return datetime.now(UTC) + delay
