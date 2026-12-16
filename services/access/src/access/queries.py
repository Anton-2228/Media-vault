"""Операции чтения, которые выполняются внутри одного запроса: запрос метаинформации.

Id такой операции назначает сервис доступа, заранее выданный id не нужен. Операция проходит
из «создана» в «завершена» или «ошибка» в том же запросе, а крайний срок «создана» нужен на
случай, если сервис упал посреди запроса.
"""

import json
import logging
import unicodedata
from base64 import urlsafe_b64decode, urlsafe_b64encode
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Annotated, Any
from uuid import UUID, uuid4

from pydantic import AfterValidator, BaseModel, BeforeValidator, Field

from access import naming
from access.operations import Client, RejectedError
from access.policy import AccessPolicy
from access.wrapper_client import (
    IndexEntry,
    IndexPosition,
    IndexSearch,
    Operation,
    OperationState,
    OperationType,
    WrapperClient,
)

logger = logging.getLogger(__name__)

# Столько id принимает поиск обертки за один вызов.
MAX_FILE_IDS = 1000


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
    source: Annotated[list[str], AfterValidator(naming.source)] | None = None
    # Тип файла — расширение без точки, без учета регистра.
    extension: (
        Annotated[str, AfterValidator(lambda value: unicodedata.normalize("NFC", value))] | None
    ) = None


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
    # Нет, если страница последняя.
    next_cursor: str | None


class MetadataQueries:
    def __init__(
        self,
        wrapper: WrapperClient,
        policy: AccessPolicy,
        *,
        deadline: timedelta,
        max_page_size: int,
    ) -> None:
        self._wrapper = wrapper
        self._policy = policy
        self._deadline = deadline
        self._max_page_size = max_page_size

    def query(self, client: Client, request: MetadataQueryRequest) -> MetadataPage:
        if not self._policy.allows(client.id, OperationType.METADATA_QUERY, request.file_ids or ()):
            logger.info(
                "metadata query rejected", extra={"client_id": client.id, "reason": "forbidden"}
            )
            raise RejectedError("forbidden")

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
        operation, _ = self._wrapper.create_operation(
            operation_id=uuid4(),
            type=OperationType.METADATA_QUERY,
            # Что запрошено: после проверки и приведения к NFC, с фактическим размером страницы.
            params=request.model_dump(mode="json") | {"limit": search.limit},
            client_id=client.id,
            client_name=client.name,
            deadline=datetime.now(UTC) + self._deadline,
        )
        context = {"operation_id": operation.id, "client_id": client.id}
        try:
            page = self._wrapper.search_index(search)
            # shortcut: json, которого нет по пути из индекса, проваливает весь запрос; блокировки
            # и расхождение индекса с json разбирает шаг 3.1б.
            files = [json.loads(self._wrapper.read(entry.metadata_path)) for entry in page.entries]
            next_cursor = _encode_cursor(page.entries[-1]) if page.more else None
            self._wrapper.add_step(
                operation.id,
                step_id=uuid4(),
                number=1,
                expected_state=OperationState.CREATED,
                data={"type": "query_result", "found": len(files), "next_cursor": next_cursor},
            )
            self._wrapper.complete(operation)
        except Exception:
            self._fail(operation, context)
            raise
        logger.info("metadata query completed", extra=context | {"found": len(files)})
        return MetadataPage(operation_id=operation.id, files=files, next_cursor=next_cursor)

    def _fail(self, operation: Operation, context: dict[str, Any]) -> None:
        """Поиск или чтение не удались: операция переводится в «ошибка». Саму ошибку пишет в лог
        обработчик ответа."""
        logger.warning("metadata query failed", extra=context)
        try:
            self._wrapper.transition(operation, OperationState.FAILED)
        except Exception as error:
            # Операцию в «создана» переведет в «ошибка» задача крайних сроков.
            logger.warning("metadata query left in created", extra=context | {"error": str(error)})
