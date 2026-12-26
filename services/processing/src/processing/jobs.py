"""Выполнение заданий: обработка загрузки, подмены, изменения метаинформации и удаления, откат
шагов, очистка корзины.

Задание несет только id операции и состояние, все параметры берутся из операции. Правила —
раздел «ОПЕРАЦИИ» спецификации: «Идемпотентность шагов», «Работа с кафкой в сервисе обработки
файлов», «Откат идет так». Шаг сначала выполняется, потом записывается, поэтому каждый шаг
перед действием смотрит фактическое состояние хранилища.
"""

import json
import logging
import tempfile
import threading
import time
from collections.abc import Callable
from contextlib import closing
from datetime import timedelta
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import Any, TypeVar
from uuid import UUID

from processing import content_type
from processing.kafka import KafkaSendError, Producer
from processing.metadata import (
    changed_json,
    file_path,
    index_entry,
    metadata_path,
    replaced_json,
    upload_json,
)
from processing.metrics import JOB_DURATION, LOST_FILES
from processing.wrapper_client import (
    IndexEntry,
    Operation,
    OperationState,
    StorageRefusedError,
    WrapperClient,
    WrapperRefusedError,
    WrapperUnavailableError,
)

logger = logging.getLogger(__name__)

RESULT_FORMAT_VERSION = 1

T = TypeVar("T")


class StepType(StrEnum):
    """Значение `type` в данных шага. `transfer_result` пишет сервис доступа, остальные — этот."""

    TRANSFER_RESULT = "transfer_result"
    MOVE = "move"
    WRITE_JSON = "write_json"
    INDEX_ENTRY = "index_entry"
    UNDO = "undo"
    # Файл отклонен: причина для сервиса-пользователя. В хранилище ничего не меняет.
    REJECTED = "rejected"


# Вид задания по состоянию из сообщения: метка метрики заданий.
_KINDS = {
    OperationState.PROCESSING: "process",
    OperationState.ROLLING_BACK: "roll_back",
    OperationState.COMPLETED: "clean_trash",
}


class Outcome(StrEnum):
    """Исход задания. Оффсет подтверждается при любом, кроме `revoked`."""

    PROCESSED = "processed"
    PROCESSING_FAILED = "processing_failed"
    STEPS_ROLLED_BACK = "steps_rolled_back"
    ROLLBACK_FAILED = "rollback_failed"
    TRASH_CLEANED = "trash_cleaned"
    # Операция уже не в состоянии из сообщения.
    STALE = "stale"
    # Правило 4а: партиция отозвана.
    REVOKED = "revoked"
    # Правило 4б: обертка отказала в записи шага, файловом действии или переходе.
    STEP_REFUSED = "step_refused"
    # Правило 5: обертка или хранилище недоступны.
    STORAGE_UNAVAILABLE = "storage_unavailable"
    # Ошибка в коде или в данных, которую задание не умеет обработать.
    ERROR = "error"


class StepError(Exception):
    """Ошибка шага: данные не такие, каких ждет шаг, или задание не уложилось в срок."""


class FileRejectedError(StepError):
    """Присланный файл не годится. Причину записывают в операцию: ее видит сервис-пользователь."""

    def __init__(self, code: str, **details: Any) -> None:
        super().__init__(code)
        self.reason = {"code": code} | details


class _Revoked(Exception):
    """Партиция отозвана: задание прерывается без записи шага, перехода и результата."""


def _temp_directory(operation_id: UUID) -> str:
    return f"temp/{operation_id}"


def _trash_path(operation_id: UUID, path: str) -> str:
    """Путь в корзине повторяет путь в хранилище: одноименные файлы разных источников не
    сталкиваются."""
    return f"trash/{operation_id}/{path}"


class _Job:
    """Одно выполнение задания. Действия идут с номером следующего шага и состоянием
    операции: обертка откажет, если шаг уже записал другой исполнитель."""

    def __init__(
        self,
        wrapper: WrapperClient,
        operation: Operation,
        cancelled: threading.Event,
        deadline: float,
    ) -> None:
        self.operation = operation
        self.steps = wrapper.list_steps(operation.id)
        self._wrapper = wrapper
        self._cancelled = cancelled
        self._deadline = deadline

    def _action(self) -> dict[str, Any]:
        """Условие файлового действия. Правило 4а: после отзыва партиции задание не делает
        больше ни одного действия, в том числе следующего действия того же шага."""
        self.check_revoked()
        return {"expected_state": self.operation.state, "step_number": len(self.steps) + 1}

    @property
    def _context(self) -> dict[str, Any]:
        return {"operation_id": self.operation.id, "step_number": len(self.steps) + 1}

    def check_revoked(self) -> None:
        if self._cancelled.is_set():
            raise _Revoked

    def start_step(self) -> None:
        self.check_revoked()
        if time.monotonic() > self._deadline:
            raise StepError("job exceeded its maximum duration")

    def record(self, data: dict[str, Any]) -> None:
        # Правило 4а: выполненный шаг после отзыва партиции не записывается.
        self.check_revoked()
        number = len(self.steps) + 1
        self.steps.append(
            self._wrapper.add_step(
                self.operation.id, number=number, expected_state=self.operation.state, data=data
            )
        )

    def move(self, source: str, target: str) -> None:
        """Перемещение по правилам идемпотентности: смотрит оба пути, прежде чем действовать."""
        # Чтения путей не атомарны: другой исполнитель того же шага может переместить файл, а
        # затем удалить исходный, между нашими чтениями и действием. Тогда проверка повторяется;
        # больше двух изменений он не сделает.
        for _ in range(3):
            source_info = self._wrapper.file_info(source)
            target_info = self._wrapper.file_info(target)
            if target_info.exists and not source_info.exists:
                return
            if not source_info.exists:
                LOST_FILES.inc()
                logger.error(
                    "file is lost: neither path holds it",
                    extra=self._context | {"source": source, "target": target},
                )
                raise StepError("file is lost: neither path holds it")
            try:
                if not target_info.exists:
                    self._wrapper.move(
                        self.operation.id, source=source, target=target, **self._action()
                    )
                    return
                # Размеры одного и того же файла совпадают при любом порядке чтений.
                if source_info.size != target_info.size:
                    raise StepError("source and target hold different files")
                source_info = self._wrapper.file_info(source, sha256=True)
                target_info = self._wrapper.file_info(target, sha256=True)
                if not (source_info.exists and target_info.exists):
                    continue
                if source_info.sha256 != target_info.sha256:
                    raise StepError("source and target hold different files")
                self._wrapper.delete_file(self.operation.id, path=source, **self._action())
                return
            except StorageRefusedError:
                continue
        raise StepError("paths keep changing during the move")

    def write_json(self, path: str, content: dict[str, Any]) -> None:
        self._wrapper.write_json(self.operation.id, path=path, content=content, **self._action())

    def from_json(self, path: str, derive: Callable[[dict[str, Any]], T]) -> T:
        """Вывести из json хранилища. Json, который не разобрать или не той формы, — данные не
        такие, каких ждет шаг."""
        raw = self._wrapper.read(path)
        try:
            return derive(json.loads(raw))
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            raise StepError(f"{path} is not a metadata json: {error!r}") from error

    def delete_file(self, path: str) -> None:
        self._wrapper.delete_file(self.operation.id, path=path, **self._action())

    def delete_directory(self, path: str) -> None:
        self._wrapper.delete_directory(self.operation.id, path=path, **self._action())

    def set_index_entry(
        self, data: dict[str, Any], entry: dict[str, Any], history: list[dict[str, Any]]
    ) -> None:
        """Индексная запись и шаг записываются одной транзакцией обертки."""
        self.check_revoked()
        number = len(self.steps) + 1
        self.steps.append(
            self._wrapper.set_index_entry(
                self.operation.id,
                number=number,
                expected_state=self.operation.state,
                data=data,
                entry=entry,
                history=history,
            )
        )

    def delete_index_entry(self, data: dict[str, Any], file_id: UUID) -> None:
        self.check_revoked()
        number = len(self.steps) + 1
        self.steps.append(
            self._wrapper.delete_index_entry(
                self.operation.id,
                number=number,
                expected_state=self.operation.state,
                data=data,
                file_id=file_id,
            )
        )


class JobRunner:
    """Выполняет задание по id операции и состоянию из сообщения и отправляет результат."""

    def __init__(
        self,
        wrapper: WrapperClient,
        producer: Producer,
        *,
        results_topic: str,
        max_duration: timedelta,
    ) -> None:
        self._wrapper = wrapper
        self._producer = producer
        self._results_topic = results_topic
        self._max_duration = max_duration.total_seconds()

    def run(self, operation_id: UUID, state: str, cancelled: threading.Event) -> Outcome:
        started = time.monotonic()
        context: dict[str, Any] = {"operation_id": operation_id, "job_state": state}
        try:
            outcome = self._run(operation_id, state, cancelled, started, context)
        except _Revoked:
            outcome = Outcome.REVOKED
            logger.warning("job interrupted: partition revoked", extra=context)
        except WrapperRefusedError as refusal:
            # Шаг записал или операцию перевел другой исполнитель: задание ведет он.
            outcome = Outcome.STEP_REFUSED
            logger.warning(
                "job stopped: knowledge base refused", extra=context | {"reason": refusal.reason}
            )
        except WrapperUnavailableError as error:
            # Операцию подхватит повторная отправка задания сервисом доступа.
            outcome = Outcome.STORAGE_UNAVAILABLE
            logger.error(
                "job stopped: storage is unavailable", extra=context | {"error": str(error)}
            )
        except Exception:
            outcome = Outcome.ERROR
            logger.exception("job failed", extra=context)
        JOB_DURATION.labels(_KINDS.get(state, "unknown"), outcome).observe(
            time.monotonic() - started
        )
        return outcome

    def _run(
        self,
        operation_id: UUID,
        state: str,
        cancelled: threading.Event,
        started: float,
        context: dict[str, Any],
    ) -> Outcome:
        if cancelled.is_set():
            raise _Revoked
        operation = self._wrapper.get_operation(operation_id)
        context["client_id"] = operation.client_id
        if operation.state != state:
            logger.warning("stale job", extra=context | {"state": operation.state})
            return Outcome.STALE

        if state == OperationState.COMPLETED:
            # Очистка корзины шагом не является: обертка проверяет только состояние.
            self._wrapper.clean_trash(operation.id)
            logger.info("operation trash cleaned", extra=context)
            self._send_result(operation, context)
            return Outcome.TRASH_CLEANED

        job = _Job(self._wrapper, operation, cancelled, started + self._max_duration)
        if state == OperationState.PROCESSING:
            return self._process(job, context)
        if state == OperationState.ROLLING_BACK:
            return self._roll_back(job, context)
        raise ValueError(f"no job for state {state}")

    def _process(self, job: _Job, context: dict[str, Any]) -> Outcome:
        if any(step.data["type"] == StepType.REJECTED for step in job.steps):
            # Задание прервалось между записью причины и переходом.
            return self._finish(job, OperationState.PROCESSING_FAILED, context)
        try:
            match job.operation.type:
                case "upload":
                    steps = self._upload_steps(job)
                case "metadata_change":
                    steps = self._change_steps(job, changed_json)
                case "replace":
                    steps = self._change_steps(job, replaced_json, replaces_file=True)
                case "delete":
                    steps = self._delete_steps(job)
                case other:
                    raise StepError(f"no processing for operation type {other}")
            # Шаги сервиса обработки идут после шагов сервиса доступа: продолжаем с первого
            # незаписанного.
            done = sum(1 for step in job.steps if step.data["type"] != StepType.TRANSFER_RESULT)
            for step in steps[done:]:
                job.start_step()
                step()
        except (StepError, StorageRefusedError) as error:
            # Отказ хранилища по содержанию запроса повтором не лечится: это тоже ошибка шага.
            logger.warning("processing step failed", extra=context | {"error": str(error)})
            if isinstance(error, FileRejectedError):
                job.record({"type": StepType.REJECTED} | error.reason)
            return self._finish(job, OperationState.PROCESSING_FAILED, context)
        return self._finish(job, OperationState.PROCESSED, context)

    def _upload_steps(self, job: _Job) -> list[Callable[[], None]]:
        operation = job.operation
        params = operation.params
        target = file_path(params["source"], params["stored_name"])
        json_path = metadata_path(params["source"], params["stored_name"])
        content = upload_json(operation)

        def move() -> None:
            self._move_from_temp(job, target)

        def write_json() -> None:
            job.write_json(json_path, content)
            job.record({"type": StepType.WRITE_JSON, "path": json_path})

        def set_index_entry() -> None:
            entry, history = index_entry(content)
            data = {"type": StepType.INDEX_ENTRY, "action": "create", "file_id": entry["file_id"]}
            job.set_index_entry(data, entry, history)

        return [move, write_json, set_index_entry]

    @staticmethod
    def _move_from_temp(job: _Job, target: str) -> None:
        source = job.operation.params["temp_path"]
        job.move(source, target)
        # Перемещение директорию временного хранения не удаляет.
        job.delete_directory(_temp_directory(job.operation.id))
        job.record({"type": StepType.MOVE, "source": source, "target": target})

    def _check_content(self, job: _Job, entry: IndexEntry) -> None:
        """Подходит ли новый файл расширению прежнего. Парсерам нужен файл целиком на диске."""
        params = job.operation.params
        with tempfile.NamedTemporaryFile() as file:
            with closing(self._wrapper.iter_content(params["temp_path"])) as chunks:
                for chunk in chunks:
                    # Большой файл копируется минуты: отзыв партиции и срок задания действуют.
                    job.start_step()
                    file.write(chunk)
            file.flush()
            previous = self._wrapper.read_head(entry.file_path, content_type.HEAD_SIZE)
            verdict = content_type.check(entry.extension, Path(file.name), previous)
        if verdict == content_type.Verdict.MISMATCH:
            raise FileRejectedError("content_type_mismatch", extension=entry.extension)
        # Названное расширение сервис доступа сверил при создании операции.
        if verdict == content_type.Verdict.UNPROVABLE and params.get("extension") is None:
            raise FileRejectedError("extension_required", extension=entry.extension)

    def _indexed(self, file_id: UUID) -> IndexEntry:
        entry = self._wrapper.find_index_entry(file_id)
        if entry is None:
            raise StepError("file is not in the index")
        return entry

    @staticmethod
    def _to_trash(job: _Job, path: str) -> None:
        trashed = _trash_path(job.operation.id, path)
        job.move(path, trashed)
        job.record({"type": StepType.MOVE, "source": path, "target": trashed})

    def _delete_steps(self, job: _Job) -> list[Callable[[], None]]:
        """По три шага на файл, файлы по очереди: файл в корзину, json в корзину, удаление
        индексной записи. Она удаляется последней, поэтому пути всех трех шагов — из нее."""

        def file_to_trash(file_id: UUID) -> None:
            self._to_trash(job, self._indexed(file_id).file_path)

        def json_to_trash(file_id: UUID) -> None:
            self._to_trash(job, self._indexed(file_id).metadata_path)

        def delete_index_entry(file_id: UUID) -> None:
            previous = _trash_path(job.operation.id, self._indexed(file_id).metadata_path)
            # Из json запись восстановит откат, и его же несет событие: негодный останавливает
            # удаление, пока запись цела.
            job.from_json(previous, index_entry)
            data = {
                "type": StepType.INDEX_ENTRY,
                "action": "delete",
                "file_id": str(file_id),
                "previous": previous,
            }
            job.delete_index_entry(data, file_id)

        return [
            partial(step, UUID(file_id))
            for file_id in job.operation.params["file_ids"]
            for step in (file_to_trash, json_to_trash, delete_index_entry)
        ]

    def _change_steps(
        self,
        job: _Job,
        new_json: Callable[[dict[str, Any], Operation], dict[str, Any]],
        *,
        replaces_file: bool = False,
    ) -> list[Callable[[], None]]:
        """Изменение существующего файла: прежний json в корзину, новый json, индексная запись, а
        у подмены еще прежний файл в корзину и новый на его место. Пути — из индекса: файл
        заблокирован, переместить его никто не может; дальше — из записанных шагов. Новый json
        выводится только из прежнего в корзине и операции, поэтому повтор пишет те же байты."""
        operation = job.operation
        file_id = UUID(operation.params["file_id"])

        def changed(previous: dict[str, Any]) -> dict[str, Any]:
            return new_json(previous, operation)

        # Файл и json — два шага, а не один: если второго перемещения сделать нельзя, первое уже
        # записано, и откат его отменит.
        def file_to_trash() -> None:
            entry = self._indexed(file_id)
            # До первого действия: у отклоненной подмены прежний файл не тронут. Если его на месте
            # уже нет, проверку прошла прерванная попытка, которая успела его переместить.
            if self._wrapper.file_info(entry.file_path).exists:
                self._check_content(job, entry)
            self._to_trash(job, entry.file_path)

        def json_to_trash() -> None:
            self._to_trash(job, self._indexed(file_id).metadata_path)

        def trashed_from(root: str) -> dict[str, Any]:
            """Записанный шаг, который переместил в корзину файл из `root`."""
            return next(
                step.data
                for step in job.steps
                if step.data["type"] == StepType.MOVE and step.data["source"].startswith(root)
            )

        def new_file() -> None:
            self._move_from_temp(job, trashed_from("file_storage/")["source"])

        def write_json() -> None:
            moved = trashed_from("metadata/")
            job.write_json(moved["source"], job.from_json(moved["target"], changed))
            job.record({"type": StepType.WRITE_JSON, "path": moved["source"]})

        def set_index_entry() -> None:
            previous = trashed_from("metadata/")["target"]
            entry, history = job.from_json(previous, lambda content: index_entry(changed(content)))
            data = {
                "type": StepType.INDEX_ENTRY,
                "action": "update",
                "file_id": str(file_id),
                "previous": previous,
            }
            job.set_index_entry(data, entry, history)

        if replaces_file:
            return [file_to_trash, json_to_trash, new_file, write_json, set_index_entry]
        return [json_to_trash, write_json, set_index_entry]

    def _roll_back(self, job: _Job, context: dict[str, Any]) -> Outcome:
        undone = {step.data["step"] for step in job.steps if step.data["type"] == StepType.UNDO}
        to_undo = [
            step
            for step in reversed(job.steps)
            if step.data["type"] not in (StepType.UNDO, StepType.REJECTED)
            and step.number not in undone
        ]
        try:
            for step in to_undo:
                job.start_step()
                self._undo(job, step.number, step.data)
        except (StepError, StorageRefusedError) as error:
            # Операция остается в «откатывается»: сервис доступа повторит откат позже.
            logger.warning("rollback step failed", extra=context | {"error": str(error)})
            job.check_revoked()
            self._send_result(job.operation, context)
            return Outcome.ROLLBACK_FAILED
        return self._finish(job, OperationState.STEPS_ROLLED_BACK, context)

    def _undo(self, job: _Job, number: int, data: dict[str, Any]) -> None:
        """Отменить шаг и записать отмену. Повторная отмена отмененного не ошибка."""
        undo = {"type": StepType.UNDO, "step": number}
        match data["type"]:
            case StepType.TRANSFER_RESULT:
                # Файл во временном хранилище записал gateway, а удаляет этот сервис.
                if data["result"] == "completed":
                    job.delete_directory(_temp_directory(job.operation.id))
                job.record(undo)
            case StepType.MOVE:
                job.move(data["target"], data["source"])
                job.record(undo)
            case StepType.WRITE_JSON:
                # Прежний json, если он был, лежит в корзине и вернется отменой своего шага.
                job.delete_file(data["path"])
                job.record(undo)
            case StepType.INDEX_ENTRY if data["action"] == "create":
                job.delete_index_entry(undo, UUID(data["file_id"]))
            case StepType.INDEX_ENTRY if data["action"] in ("update", "delete"):
                # Запись задается заново по прежнему json из корзины вместе со всей историей.
                entry, history = job.from_json(data["previous"], index_entry)
                job.set_index_entry(undo, entry, history)
            case _:
                raise StepError(f"step {number} cannot be undone: {data}")

    def _finish(self, job: _Job, new_state: OperationState, context: dict[str, Any]) -> Outcome:
        job.check_revoked()
        operation = self._wrapper.transition(job.operation, new_state)
        logger.info("operation transitioned", extra=context | {"to_state": new_state})
        self._send_result(operation, context)
        return Outcome(new_state)

    def _send_result(self, operation: Operation, context: dict[str, Any]) -> None:
        result = {
            "format_version": RESULT_FORMAT_VERSION,
            "operation_id": str(operation.id),
            "state": operation.state,
        }
        try:
            self._producer.send(self._results_topic, operation.id, result)
        except KafkaSendError as error:
            # Операцию подхватит периодическая задача сервиса доступа по времени в состоянии.
            logger.error("result not sent to kafka", extra=context | {"error": str(error)})
            return
        logger.info("result sent", extra=context | {"state": operation.state})
