"""Операции чтения: запрос метаинформации, запрос списка источников и скачивание.

Id такой операции назначает сервис доступа, заранее выданный id не нужен. Запрос метаинформации
и списка источников проходит из «создана» в «завершена» или «ошибка» в том же запросе, а крайний
срок «создана» нужен на случай, если сервис упал посреди запроса: тогда операцию переводит в
«ошибка» задача крайних сроков. Скачивание после выдачи токенов остается в «создана» до
результатов передач или ttl токенов; отклоненное после создания переводится в «ошибка».
"""

import json
import logging
from base64 import urlsafe_b64decode, urlsafe_b64encode
from collections.abc import Collection, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Annotated, Any
from uuid import UUID, uuid4

from pydantic import AfterValidator, BaseModel, BeforeValidator, Field

from access import naming
from access.metadata import Extension
from access.metrics import METADATA_DIVERGENCES
from access.operations import Client, FileIds, RejectedError
from access.owner import FILES_NOT_FOUND_STEP
from access.policy import AccessPolicy
from access.tokens import TokenSigner
from access.wrapper_client import (
    MAX_FILE_IDS,
    IndexEntry,
    IndexPosition,
    IndexSearch,
    Operation,
    OperationState,
    OperationType,
    Source,
    StorageRefusedError,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)

SourceElements = Annotated[list[str], AfterValidator(naming.source)]


class ClientRole(StrEnum):
    """Как сервис-пользователь из фильтра связан с файлом."""

    ANY = "any"  # встречается в истории изменений
    ADDED = "added"  # добавил файл
    LAST_MODIFIED = "last_modified"  # изменил последним


def _decode_cursor(cursor: Any) -> Any:
    """Курсор — позиция последней отданной записи, json в base64url. Клиенту он непрозрачен:
    порядок выдачи можно поменять, не меняя контракта."""
    if isinstance(cursor, str):
        return IndexPosition.model_validate_json(urlsafe_b64decode(cursor))
    return cursor


def _encode_cursor(entry: IndexEntry) -> str:
    position = IndexPosition(added_at=entry.added_at, file_id=entry.file_id)
    return urlsafe_b64encode(position.model_dump_json().encode()).decode()


class Filters(BaseModel):
    """Фильтры запроса метаинформации. Источник проверен и приведен к NFC, как при загрузке."""

    client_id: UUID | None = None
    # Без `client_id` не действует.
    client_role: ClientRole = ClientRole.ANY
    # Подходят файлы источника и всех его подисточников.
    source: SourceElements | None = None
    # Тип файла — расширение без точки, без учета регистра.
    extension: Extension | None = None


class MetadataQueryRequest(BaseModel):
    """По id файлов, по фильтрам или по тому и другому вместе; без условий подходят все файлы.
    Ответ идет страницами: `cursor` из прошлого ответа дает следующую."""

    file_ids: list[UUID] | None = Field(None, min_length=1, max_length=MAX_FILE_IDS)
    filters: Filters = Filters()
    # Больше предела из настроек не отдается: страница урезается до него.
    limit: int = Field(100, ge=1)
    cursor: Annotated[IndexPosition | None, BeforeValidator(_decode_cursor)] = None


class MetadataPage(BaseModel):
    operation_id: UUID
    # Json с метаинформацией каждого найденного файла целиком.
    files: list[dict[str, Any]]
    # Найденные файлы, над которыми идет изменяющая операция: их метаинформация не отдается.
    changing: list[UUID]
    # Нет, если страница последняя.
    next_cursor: str | None


class SourceListingRequest(BaseModel):
    """Без источника — верхний уровень, с источником — его подисточники."""

    source: SourceElements | None = None


class SourceListingPage(BaseModel):
    operation_id: UUID
    sources: list[Source]


class DownloadRequest(BaseModel):
    file_ids: FileIds


@dataclass(frozen=True)
class Download:
    operation: Operation
    # Токен скачивания каждого запрошенного файла.
    tokens: dict[UUID, str]


def _matches(entry: IndexEntry, content: Any) -> bool:
    """Json соответствует индексной записи: тот же файл, то же содержимое, та же последняя
    запись истории. Иначе одна из сторон отстала от другой."""
    try:
        system = content["system"]
        return (
            system["file_id"] == str(entry.file_id)
            and system["sha256"] == entry.sha256
            and datetime.fromisoformat(system["history"][-1]["changed_at"]) == entry.modified_at
        )
    except KeyError, IndexError, TypeError, ValueError:
        return False


class ReadQueries:
    def __init__(
        self,
        wrapper: WrapperClient,
        signer: TokenSigner,
        policy: AccessPolicy,
        *,
        deadline: timedelta,
        download_token_ttl: timedelta,
        max_page_size: int,
    ) -> None:
        self._wrapper = wrapper
        self._signer = signer
        self._policy = policy
        self._deadline = deadline
        self._download_token_ttl = download_token_ttl
        self._max_page_size = max_page_size

    def query_metadata(self, client: Client, request: MetadataQueryRequest) -> MetadataPage:
        self._check_policy(client, OperationType.METADATA_QUERY, request.file_ids or ())
        filters = request.filters
        search = IndexSearch(
            file_ids=request.file_ids,
            client_id=filters.client_id,
            client_role=filters.client_role,
            source="/".join(filters.source) if filters.source else None,
            extension=filters.extension,
            after=request.cursor,
            limit=min(request.limit, self._max_page_size),
        )
        # Что запрошено: после проверки и приведения к NFC, с фактическим размером страницы.
        params = request.model_dump(mode="json") | {"limit": search.limit}
        with self._operation(client, OperationType.METADATA_QUERY, params) as (operation, context):
            page = self._wrapper.search_index(search)
            files, changing, diverged = self._read(page.entries, context)
            if request.file_ids and request.cursor is None:
                # Запрошенный файл, который незавершенное удаление уже убрало из индекса.
                found = {entry.file_id for entry in page.entries}
                absent = [file_id for file_id in request.file_ids if file_id not in found]
                changing += self._wrapper.find_locked(absent) if absent else ()
            # По последней найденной записи, даже если она изменяется: иначе ее бы отдали снова.
            next_cursor = _encode_cursor(page.entries[-1]) if page.more else None
            self._complete(
                operation,
                {
                    "type": "query_result",
                    "found": len(files),
                    "changing": [str(file_id) for file_id in changing],
                    "diverged": [str(file_id) for file_id in diverged],
                    "next_cursor": next_cursor,
                },
            )
        logger.info(
            "metadata query completed",
            extra=context | {"found": len(files), "changing": len(changing)},
        )
        return MetadataPage(
            operation_id=operation.id, files=files, changing=changing, next_cursor=next_cursor
        )

    def list_sources(self, client: Client, request: SourceListingRequest) -> SourceListingPage:
        """Источники следующего уровня. Считаются только по индексу, блокировок не учитывают."""
        self._check_policy(client, OperationType.SOURCE_LISTING, ())
        source = "/".join(request.source) if request.source else None
        params = request.model_dump(mode="json")
        with self._operation(client, OperationType.SOURCE_LISTING, params) as (operation, context):
            listing = self._wrapper.list_sources(source)
            if not listing.exists:
                raise RejectedError("source_not_found", {"operation_id": str(operation.id)})
            self._complete(operation, {"type": "listing_result", "found": len(listing.sources)})
        logger.info("source listing completed", extra=context | {"found": len(listing.sources)})
        return SourceListingPage(operation_id=operation.id, sources=listing.sources)

    def create_download(self, client: Client, request: DownloadRequest) -> Download:
        """Операция скачивания и токен на каждый файл. Файл, удаленный или заблокированный
        после проверки, отклонит проверка токена."""
        self._check_policy(client, OperationType.DOWNLOAD, request.file_ids)
        params = request.model_dump(mode="json")
        # ttl токенов: по нему операция завершается, даже если часть файлов не скачана.
        ttl = self._download_token_ttl
        with self._operation(client, OperationType.DOWNLOAD, params, ttl) as (operation, context):
            search = IndexSearch(file_ids=request.file_ids, limit=len(request.file_ids))
            found = {entry.file_id for entry in self._wrapper.search_index(search).entries}
            missing = [file_id for file_id in request.file_ids if file_id not in found]
            if missing:
                # Удаляемый файл может вернуться откатом: его, как заблокированный, отклонит
                # проверка токена.
                locked = self._wrapper.find_locked(missing)
                missing = [str(file_id) for file_id in missing if file_id not in locked]
            if missing:
                # Причина — шагом: по нему задача крайних сроков отличит отказ, который не
                # удалось перевести в «ошибка», от скачивания, у которого истек ttl токенов.
                self._wrapper.add_step(
                    operation.id,
                    step_id=uuid4(),
                    number=1,
                    expected_state=OperationState.CREATED,
                    data={"type": FILES_NOT_FOUND_STEP, "file_ids": missing},
                )
                details = {"operation_id": str(operation.id), "file_ids": missing}
                raise RejectedError("files_not_found", details)
            tokens = {file_id: self._signer.issue() for file_id in request.file_ids}
            self._wrapper.replace_tokens(operation.id, {t: f for f, t in tokens.items()})
        logger.info("download operation created", extra=context | {"files": len(tokens)})
        return Download(operation, tokens)

    def _read(
        self, entries: list[IndexEntry], context: dict[str, Any]
    ) -> tuple[list[dict[str, Any]], list[UUID], list[UUID]]:
        """Json найденных файлов, id изменяемых и id файлов, у которых json расходится с индексом.

        Блокировки проверяются после чтения json: изменяющая операция могла начаться между
        чтением индекса и чтением json, и прочитанное тогда может оказаться корзиной операции.
        """
        contents = {entry.file_id: self._read_json(entry) for entry in entries}
        locked = self._wrapper.find_locked(contents) if contents else set()
        unmatched = [
            file_id
            for file_id, content in contents.items()
            if content is None and file_id not in locked
        ]
        diverged = []
        if unmatched:
            # Операция могла завершиться между чтением индекса и чтением json: один повтор.
            # Файла, удаленного за это время, в индексе уже нет, и в ответ он не попадает.
            search = IndexSearch(file_ids=unmatched, limit=len(unmatched))
            for entry in self._wrapper.search_index(search).entries:
                contents[entry.file_id] = self._read_json(entry)
                if contents[entry.file_id] is None:
                    diverged.append(entry.file_id)
            # Изменяющая операция могла начаться и во время повтора.
            locked |= self._wrapper.find_locked(diverged) if diverged else set()
            diverged = [file_id for file_id in diverged if file_id not in locked]
            for file_id in diverged:
                logger.error(
                    "metadata json diverges from the index", extra=context | {"file_id": file_id}
                )
            METADATA_DIVERGENCES.inc(len(diverged))
        files = [
            content
            for file_id, content in contents.items()
            if content is not None and file_id not in locked
        ]
        return files, [file_id for file_id in contents if file_id in locked], diverged

    def _read_json(self, entry: IndexEntry) -> dict[str, Any] | None:
        """Json файла или `None`, если его нет по пути из индекса или он не соответствует
        индексной записи."""
        try:
            content = json.loads(self._wrapper.read(entry.metadata_path))
        except StorageRefusedError, ValueError:
            return None
        return content if _matches(entry, content) else None

    def _check_policy(
        self, client: Client, type: OperationType, file_ids: Collection[UUID]
    ) -> None:
        if not self._policy.allows(client.id, type, file_ids):
            logger.info(
                "read rejected",
                extra={"client_id": client.id, "type": type, "reason": "forbidden"},
            )
            raise RejectedError("forbidden")

    @contextmanager
    def _operation(
        self,
        client: Client,
        type: OperationType,
        params: dict[str, Any],
        deadline: timedelta | None = None,
    ) -> Iterator[tuple[Operation, dict[str, Any]]]:
        """Операция чтения в «создана» на время блока. Блок, который не завершил операцию
        (`_complete`) и бросил исключение, переводит ее в «ошибка». Крайний срок по умолчанию —
        у чтения внутри запроса."""
        try:
            operation, _ = self._wrapper.create_operation(
                operation_id=uuid4(),
                type=type,
                params=params,
                client_id=client.id,
                client_name=client.name,
                deadline=datetime.now(UTC) + (deadline or self._deadline),
            )
        except WrapperRefusedError as refusal:
            if refusal.reason == "index_rebuilding":
                logger.info(
                    "read rejected",
                    extra={"client_id": client.id, "type": type, "reason": "system_initializing"},
                )
                raise RejectedError("system_initializing") from refusal
            raise
        context = {"operation_id": operation.id, "client_id": client.id, "type": type}
        try:
            yield operation, context
        except Exception as error:
            self._fail(operation, context, error)
            raise

    def _complete(self, operation: Operation, result: dict[str, Any]) -> None:
        """Итог — шагом, затем перевод в «завершена»."""
        self._wrapper.add_step(
            operation.id,
            step_id=uuid4(),
            number=1,
            expected_state=OperationState.CREATED,
            data=result,
        )
        self._wrapper.complete(operation)

    def _fail(self, operation: Operation, context: dict[str, Any], error: Exception) -> None:
        """Операция переводится в «ошибка». Отказ запросу пишется в INFO, ошибку чтения пишет
        в лог обработчик ответа."""
        if isinstance(error, RejectedError):
            logger.info("read operation rejected", extra=context | {"reason": error.code})
        else:
            logger.warning("read operation failed", extra=context)
        try:
            self._wrapper.transition(operation, OperationState.FAILED)
        except Exception as transition_error:
            # Операцию в «создана» переведет в «ошибка» задача крайних сроков.
            logger.warning(
                "read operation left in created", extra=context | {"error": str(transition_error)}
            )
