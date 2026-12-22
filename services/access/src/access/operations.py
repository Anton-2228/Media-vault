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
from access.metadata import storable, text
from access.owner import OwnerActions
from access.policy import AccessPolicy
from access.tokens import TokenSigner
from access.wrapper_client import (
    FileName,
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


class UploadRequest(BaseModel):
    """Запрос создания загрузки. Источник и имя проверены и приведены к NFC."""

    operation_id: UUID
    source: Annotated[list[str], AfterValidator(naming.source)]
    name: Annotated[str, AfterValidator(naming.file_name)]
    keep_name: bool
    size: int = Field(ge=0)
    sha256: Annotated[str, Field(pattern="^[0-9a-fA-F]{64}$"), AfterValidator(str.lower)]
    # Становится пространством сервиса-пользователя в разделе custom. Массив, скаляр и значения,
    # которые нельзя сохранить без потерь, — 422.
    metadata: Annotated[dict[str, Any], AfterValidator(storable)] = {}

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


@dataclass(frozen=True)
class Upload:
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
        if operation.state != OperationState.CREATED:
            logger.info("upload creation repeated, operation has moved on", extra=context)
            return Upload(operation, created, None)

        # Повтор выдает токен заново, прежний аннулируется. Крайний срок не меняется, иначе
        # повторами можно было бы держать имя бесконечно.
        token = self._signer.issue()
        try:
            self._wrapper.replace_tokens(operation.id, [token])
        except WrapperRefusedError as refusal:
            logger.info("operation left created before token was issued", extra=context)
            return Upload(refusal.operation or operation, created, None)
        message = "upload operation created" if created else "upload creation repeated"
        logger.info(message, extra=context)
        return Upload(operation, created, token)

    def create_metadata_change(
        self, client: Client, request: MetadataChangeRequest
    ) -> tuple[Operation, bool]:
        """Создать изменение метаинформации и сразу отправить задание: «создана» у него
        мгновенное. Второе значение — создана ли операция этим запросом. Ответ — операция в
        фактическом состоянии, в том числе если переход опередила задача крайних сроков."""
        context = {"operation_id": request.operation_id, "client_id": client.id}
        if not self._policy.allows(client.id, OperationType.METADATA_CHANGE, (request.file_id,)):
            raise _rejected("forbidden", context)
        # Пути файла в операции нет: его берут из индекса после блокировки, когда изменить его
        # не может никто. Что файл есть, проверяет примитив создания в своей транзакции.
        sent = request.model_dump(mode="json", exclude={"operation_id"})
        try:
            operation, created = self._wrapper.create_operation(
                operation_id=request.operation_id,
                type=OperationType.METADATA_CHANGE,
                params=sent,
                client_id=client.id,
                client_name=client.name,
                deadline=datetime.now(UTC) + self._instant_deadline,
                lock_existing_files=[request.file_id],
            )
        except WrapperRefusedError as refusal:
            raise _creation_refused(refusal, context) from refusal
        if not created and not _same(operation, OperationType.METADATA_CHANGE, sent):
            raise _rejected("params_mismatch", context)

        if operation.state == OperationState.CREATED:
            # Повтор доводит и операцию, которую первый запрос не успел перевести.
            try:
                operation = self._wrapper.transition(operation, OperationState.PROCESSING)
            except WrapperRefusedError as refusal:
                # Опередили задача крайних сроков или одновременный повтор.
                logger.info("metadata change moved on concurrently", extra=context)
                return refusal.operation or operation, created
            self._owner.send_job(operation)
        message = "metadata change created" if created else "metadata change creation repeated"
        logger.info(message, extra=context | {"state": operation.state})
        return operation, created

    def get(self, client: Client, operation_id: UUID) -> Operation:
        operation = self._wrapper.get_operation(operation_id)
        # Чужие операции сервису-пользователю не видны.
        if operation.client_id != client.id:
            raise OperationNotFoundError(operation_id)
        return operation


def _same(operation: Operation, type: OperationType, sent: dict[str, Any]) -> bool:
    """Повтор не противоречит операции: тот же тип и те же присланные параметры."""
    return operation.type == type and {field: operation.params.get(field) for field in sent} == sent


def _creation_refused(refusal: WrapperRefusedError, context: dict[str, Any]) -> RejectedError:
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
