"""Операции, которые ведет сервис доступа к файлам.

Здесь принимаются решения: что резервировать и блокировать, повтор ли это запроса создания,
выдавать ли токен. Атомарные действия выполняет сервис-обертка своими примитивами.
"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Self
from uuid import UUID, uuid4

from pydantic import AfterValidator, BaseModel, Field, model_validator

from access import naming
from access.metadata import Extension, storable, text
from access.owner import FILE_REJECTED_STEP, OwnerActions
from access.policy import AccessPolicy
from access.tokens import TokenSigner
from access.wrapper_client import (
    MAX_FILE_IDS,
    Conflicts,
    FileName,
    IndexSearch,
    Operation,
    OperationNotFoundError,
    OperationState,
    OperationType,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Client:
    """Сервис-пользователь из заголовков, которые gateway ставит по ответу сервиса авторизации."""

    id: UUID
    name: str


# Поля, которые присылает сервис-пользователь. Повтор создания сверяется с операцией по ним.
_SENT_FIELDS = {"source", "name", "keep_name", "size", "sha256", "metadata"}


# Состояния после ошибки: в операции может быть причина отказа.
_FAILED_STATES = {
    OperationState.PROCESSING_FAILED,
    OperationState.ROLLING_BACK,
    OperationState.STEPS_ROLLED_BACK,
    OperationState.ROLLED_BACK,
    OperationState.NEEDS_INTERVENTION,
}


class _TransferRequest(BaseModel):
    """Общее у операций, которые ждут файл: загрузки и подмены."""

    operation_id: UUID
    size: int = Field(ge=0)
    sha256: Annotated[str, Field(pattern="^[0-9a-fA-F]{64}$"), AfterValidator(str.lower)]
    # Поля пространства сервиса-пользователя в разделе custom. Массив, скаляр и значения, которые
    # нельзя сохранить без потерь, — 422.
    metadata: Annotated[dict[str, Any], AfterValidator(storable)] = {}


class UploadRequest(_TransferRequest):
    """Запрос создания загрузки. Источник и имя проверены и приведены к NFC."""

    source: Annotated[list[str], AfterValidator(naming.source)]
    name: Annotated[str, AfterValidator(naming.file_name)]
    keep_name: bool

    @model_validator(mode="after")
    def fits_storage_path(self) -> Self:
        # Все UUID одной длины, поэтому имя из нулевого UUID проверяет имя из любого.
        naming.path(self.source, self.stored_name(UUID(int=0)))
        return self

    def stored_name(self, file_id: UUID) -> str:
        """Имя в хранилище: присланное или, если имя не сохраняется, UUID файла."""
        if self.keep_name:
            return self.name
        return naming.file_name(naming.uuid_name(file_id, self.name))


class ReplacementRequest(_TransferRequest):
    """Запрос создания подмены. Имя, источник и расширение файла подмена не меняет."""

    file_id: UUID
    # Расширение нового файла, если известно: другое, чем у подменяемого, отклоняется до передачи.
    # Тип проверяет по содержимому сервис обработки. Если содержимое тип не доказывает, без
    # расширения он подмену отклонит.
    extension: Extension | None = None


class MetadataChangeRequest(BaseModel):
    """Запрос изменения метаинформации. Меняется только пространство создавшего операцию в
    разделе custom: его в запросе нет, оно определяется по сервису-пользователю."""

    operation_id: UUID
    file_id: UUID
    # Поля пространства, которые добавить или обновить. Проверяются, как метаинформация загрузки.
    update: Annotated[dict[str, Any], AfterValidator(storable)] = {}
    # Имена полей пространства, которые удалить. Поля, которого нет, удалять не ошибка.
    delete: list[Annotated[str, AfterValidator(text)]] = []

    @model_validator(mode="after")
    def update_and_delete_are_disjoint(self) -> Self:
        # Иначе итог зависел бы от порядка, в котором их применит сервис обработки.
        if self.update.keys() & set(self.delete):
            raise ValueError("a field must not be both updated and deleted")
        return self


# Список файлов одной операции. Повтор id не дает второго токена и второго удаления.
FileIds = Annotated[
    list[UUID],
    Field(min_length=1, max_length=MAX_FILE_IDS),
    AfterValidator(lambda file_ids: list(dict.fromkeys(file_ids))),
]


class DeletionRequest(BaseModel):
    """Запрос удаления списка файлов: удаляются все или ни один."""

    operation_id: UUID
    file_ids: FileIds


@dataclass(frozen=True)
class Upload:
    """Операция, которая ждет файл: загрузка или подмена."""

    operation: Operation
    created: bool
    # Нет, если операция уже не в «создана»: токен выдается только операции, ждущей загрузку.
    token: str | None


class RejectedError(Exception):
    """Запрос отклонен, ничего не изменено. Отклоненное создание операцию не создает, и
    выданный id остается действительным; отклоненная проверка токена его не расходует."""

    def __init__(self, code: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.details = details or {}


class OperationsService:
    def __init__(
        self,
        wrapper: WrapperClient,
        signer: TokenSigner,
        policy: AccessPolicy,
        owner: OwnerActions,
        *,
        issued_id_ttl: timedelta,
        upload_token_ttl: timedelta,
        instant_deadline: timedelta,
        max_file_size: int,
    ) -> None:
        self._wrapper = wrapper
        self._signer = signer
        self._policy = policy
        self._owner = owner
        self._issued_id_ttl = issued_id_ttl
        self._upload_token_ttl = upload_token_ttl
        self._instant_deadline = instant_deadline
        self._max_file_size = max_file_size

    def issue_id(self, client: Client) -> tuple[UUID, datetime]:
        """Выдать id изменяющей операции. Сам запрос id операцией не является."""
        operation_id = uuid4()
        expires_at = datetime.now(UTC) + self._issued_id_ttl
        self._wrapper.issue_operation_id(operation_id, client.id, expires_at)
        logger.info(
            "operation id issued", extra={"operation_id": operation_id, "client_id": client.id}
        )
        return operation_id, expires_at

    def create_upload(self, client: Client, request: UploadRequest) -> Upload:
        context = {"operation_id": request.operation_id, "client_id": client.id}
        if request.size > self._max_file_size:
            raise _rejected("file_too_large", context)
        if not self._policy.allows(client.id, OperationType.UPLOAD, ()):
            raise _rejected("forbidden", context)

        # Id нового файла назначается здесь и блокируется: до конца загрузки над ним не
        # создать ни подмену, ни удаление.
        file_id = uuid4()
        stored_name = request.stored_name(file_id)
        sent = request.model_dump(mode="json", include=_SENT_FIELDS)
        try:
            operation, created = self._wrapper.create_operation(
                operation_id=request.operation_id,
                type=OperationType.UPLOAD,
                params=sent
                | {
                    "file_id": str(file_id),
                    "stored_name": stored_name,
                    "extension": naming.extension(request.name),
                    # Файл с самого начала носит конечное имя: перемещение в Seafile его не меняет.
                    "temp_path": f"temp/{request.operation_id}/{stored_name}",
                },
                client_id=client.id,
                client_name=client.name,
                deadline=datetime.now(UTC) + self._upload_token_ttl,
                reserve_names=[FileName(source="/".join(request.source), name=stored_name)],
                lock_new_files=[file_id],
            )
        except WrapperRefusedError as refusal:
            raise _creation_refused(refusal, context) from refusal

        if not created and not _same(operation, OperationType.UPLOAD, sent):
            raise _rejected("params_mismatch", context)
        return self._with_token(operation, created, context)

    def create_replacement(self, client: Client, request: ReplacementRequest) -> Upload:
        """Создать подмену файла. Дальше она идет путем загрузки: тот же токен и та же передача."""
        context = {"operation_id": request.operation_id, "client_id": client.id}
        if request.size > self._max_file_size:
            raise _rejected("file_too_large", context)
        if not self._policy.allows(client.id, OperationType.REPLACE, (request.file_id,)):
            raise _rejected("forbidden", context)

        sent = request.model_dump(mode="json", exclude={"operation_id"})
        # Подмена читает индекс до создания операции; пока он строится, файла в нем может не быть.
        if self._wrapper.index_status().rebuilding:
            raise _rejected("system_initializing", context)
        found = self._wrapper.search_index(IndexSearch(file_ids=[request.file_id], limit=1))
        if found.entries:
            # Имя и расширение файла не меняет ни одна операция, поэтому их можно прочитать до
            # блокировки. Что файл еще есть, проверяет примитив создания в своей транзакции.
            [entry] = found.entries
            extension = request.extension
            if extension is not None and extension.lower() != entry.extension.lower():
                raise _rejected("extension_mismatch", context, {"extension": entry.extension})
            try:
                operation, created = self._wrapper.create_operation(
                    operation_id=request.operation_id,
                    type=OperationType.REPLACE,
                    # Перемещение в Seafile имя не меняет: файл сразу носит имя подменяемого.
                    params=sent | {"temp_path": f"temp/{request.operation_id}/{entry.name}"},
                    client_id=client.id,
                    client_name=client.name,
                    deadline=datetime.now(UTC) + self._upload_token_ttl,
                    lock_existing_files=[request.file_id],
                )
            except WrapperRefusedError as refusal:
                raise _creation_refused(refusal, context) from refusal
        else:
            # Новую операцию без файла не создать, но файл могли удалить после подмены, и тогда
            # это повтор ее создания.
            try:
                operation, created = self.get(client, request.operation_id), False
            except OperationNotFoundError:
                # Незавершенное удаление файл из индекса уже убрало, но может его вернуть.
                if self._wrapper.find_locked([request.file_id]):
                    conflicts = Conflicts(files_locked=[request.file_id])
                else:
                    conflicts = Conflicts(files_not_found=[request.file_id])
                details = {"conflicts": conflicts.model_dump(mode="json")}
                raise _rejected("conflicts", context, details) from None

        if not created and not _same(operation, OperationType.REPLACE, sent):
            raise _rejected("params_mismatch", context)
        return self._with_token(operation, created, context)

    def _with_token(self, operation: Operation, created: bool, context: dict[str, Any]) -> Upload:
        """Выдать токен операции, которая ждет файл. Если она уже ушла из «создана», токена нет."""
        if operation.state != OperationState.CREATED:
            logger.info(
                f"{operation.type} creation repeated, operation has moved on", extra=context
            )
            return Upload(operation, created, None)

        # Повтор выдает токен заново, прежний аннулируется. Крайний срок не меняется, иначе
        # повторами можно было бы держать имя бесконечно.
        token = self._signer.issue()
        try:
            self._wrapper.replace_tokens(operation.id, [token])
        except WrapperRefusedError as refusal:
            logger.info("operation left created before token was issued", extra=context)
            return Upload(refusal.operation or operation, created, None)
        message = "operation created" if created else "creation repeated"
        logger.info(f"{operation.type} {message}", extra=context)
        return Upload(operation, created, token)

    def create_metadata_change(
        self, client: Client, request: MetadataChangeRequest
    ) -> tuple[Operation, bool]:
        """Создать изменение метаинформации и сразу отправить задание: «создана» у него
        мгновенное. Второе значение — создана ли операция этим запросом. Ответ — операция в
        фактическом состоянии, в том числе если переход опередила задача крайних сроков."""
        context = {"operation_id": request.operation_id, "client_id": client.id}
        file_id = request.file_id
        if not self._policy.allows(client.id, OperationType.METADATA_CHANGE, (file_id,)):
            raise _rejected("forbidden", context)
        # Пути файла в операции нет: его берут из индекса после блокировки, когда изменить его
        # не может никто. Что файл есть, проверяет примитив создания в своей транзакции.
        sent = request.model_dump(mode="json", exclude={"operation_id"})
        return self._create_instant(client, OperationType.METADATA_CHANGE, sent, context, [file_id])

    def create_deletion(self, client: Client, request: DeletionRequest) -> tuple[Operation, bool]:
        """Создать удаление списка файлов и сразу отправить задание. Блокируются все файлы или ни
        один. Ответ — как у `create_metadata_change`."""
        context = {"operation_id": request.operation_id, "client_id": client.id}
        file_ids = request.file_ids
        if not self._policy.allows(client.id, OperationType.DELETE, file_ids):
            raise _rejected("forbidden", context)
        sent = request.model_dump(mode="json", exclude={"operation_id"})
        return self._create_instant(client, OperationType.DELETE, sent, context, file_ids)

    def _create_instant(
        self,
        client: Client,
        type: OperationType,
        sent: dict[str, Any],
        context: dict[str, Any],
        file_ids: list[UUID],
    ) -> tuple[Operation, bool]:
        """Операция над существующими файлами, которая не ждет передачи: создание, перевод в «в
        обработке» и задание."""
        try:
            operation, created = self._wrapper.create_operation(
                operation_id=context["operation_id"],
                type=type,
                params=sent,
                client_id=client.id,
                client_name=client.name,
                deadline=datetime.now(UTC) + self._instant_deadline,
                lock_existing_files=file_ids,
                # Запись индекса удаление стирает до своего конца. Без резервирования имя заняла бы
                # чужая загрузка, и откат не вернул бы файл на место.
                reserve_existing_names=type == OperationType.DELETE,
            )
        except WrapperRefusedError as refusal:
            raise _creation_refused(refusal, context) from refusal
        if not created and not _same(operation, type, sent):
            raise _rejected("params_mismatch", context)

        if operation.state == OperationState.CREATED:
            # Повтор доводит и операцию, которую первый запрос не успел перевести.
            try:
                operation = self._wrapper.transition(operation, OperationState.PROCESSING)
            except WrapperRefusedError as refusal:
                # Опередили задача крайних сроков или одновременный повтор.
                logger.info(f"{type} moved on concurrently", extra=context)
                return refusal.operation or operation, created
            self._owner.send_job(operation)
        message = "operation created" if created else "creation repeated"
        logger.info(f"{type} {message}", extra=context | {"state": operation.state})
        return operation, created

    def get(self, client: Client, operation_id: UUID) -> Operation:
        operation = self._wrapper.get_operation(operation_id)
        # Чужие операции сервису-пользователю не видны.
        if operation.client_id != client.id:
            raise OperationNotFoundError(operation_id)
        return operation

    def failure(self, operation: Operation) -> dict[str, Any] | None:
        """Почему сервис обработки отклонил файл операции: код и подробности. `None` — операция
        не откатывалась или причина не в присланном файле."""
        if operation.state not in _FAILED_STATES:
            return None
        for step in self._wrapper.list_steps(operation.id):
            if step.data.get("type") == FILE_REJECTED_STEP:
                return {key: value for key, value in step.data.items() if key != "type"}
        return None


def _same(operation: Operation, type: OperationType, sent: dict[str, Any]) -> bool:
    """Повтор не противоречит операции: тот же тип и те же присланные параметры."""
    return operation.type == type and {field: operation.params.get(field) for field in sent} == sent


def _creation_refused(refusal: WrapperRefusedError, context: dict[str, Any]) -> RejectedError:
    if refusal.reason == "index_rebuilding":
        return _rejected("system_initializing", context)
    if refusal.reason == "conflicts" and refusal.conflicts is not None:
        details = {"conflicts": refusal.conflicts.model_dump(mode="json")}
        return _rejected("conflicts", context, details)
    # id_not_issued, а также id_taken: операцию с этим id создал другой сервис-пользователь,
    # значит, этому id не выдавался.
    return _rejected("id_not_issued", context)


def _rejected(
    code: str, context: dict[str, Any], details: dict[str, Any] | None = None
) -> RejectedError:
    logger.info("operation creation rejected", extra=context | {"reason": code})
    return RejectedError(code, details)
