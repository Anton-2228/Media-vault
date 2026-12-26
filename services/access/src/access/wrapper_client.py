"""Клиент сервиса-обертки над базой знаний.

Модели контракта здесь собственные: сервисы не импортируют код друг друга. Контракт задает
обертка, он описан в ее `README.md`, раздел «Контракты». Незнакомые поля ответов игнорируются.
"""

from abc import ABC, abstractmethod
from collections.abc import Collection, Mapping
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

import httpx2 as httpx
from pydantic import AwareDatetime, BaseModel


class OperationType(StrEnum):
    UPLOAD = "upload"
    REPLACE = "replace"
    METADATA_CHANGE = "metadata_change"
    DELETE = "delete"
    DOWNLOAD = "download"
    METADATA_QUERY = "metadata_query"
    SOURCE_LISTING = "source_listing"


class OperationState(StrEnum):
    """Состояния, которые сервис доступа называет сам: ожидаемое и новое в переходах."""

    CREATED = "created"
    UPLOADING = "uploading"
    PROCESSING = "processing"
    PROCESSED = "processed"
    PROCESSING_FAILED = "processing_failed"
    ROLLING_BACK = "rolling_back"
    STEPS_ROLLED_BACK = "steps_rolled_back"
    COMPLETED = "completed"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"
    NEEDS_INTERVENTION = "needs_intervention"


# Столько id принимает поиск обертки за один вызов.
MAX_FILE_IDS = 1000


class Operation(BaseModel):
    """Операция в ответах обертки. Тип и состояние — строки: обертка узнает о новых раньше."""

    id: UUID
    type: str
    state: str
    version: int
    params: dict[str, Any]
    client_id: UUID
    client_name: str
    deadline: datetime
    # Служебные поля, которые ведет сервис доступа: README.md обертки, «Служебные поля».
    attempts: int = 0
    resends: int = 0
    next_attempt_at: datetime | None = None
    trash_cleaned: bool = False


class DownloadStart(BaseModel):
    """Израсходованный токен скачивания: операция и файл, который по нему отдается."""

    operation: Operation
    file_id: UUID
    # Путь файла в хранилище из индексной записи.
    file_path: str


class Batch(BaseModel):
    """Порция выборки и число всех подходящих операций."""

    total: int
    operations: list[Operation]


class Leftovers(BaseModel):
    """Сколько остатков прерванных передач удалила уборка."""

    partial_files: int
    temp_directories: int


class Step(BaseModel):
    id: UUID
    number: int
    data: dict[str, Any]


class IndexPosition(BaseModel):
    """Место записи в порядке выдачи поиска: дата добавления, затем id файла."""

    added_at: AwareDatetime
    file_id: UUID


class IndexSearch(BaseModel):
    """Условия поиска по индексу: README.md обертки, «Поиск по индексу». Действуют вместе."""

    file_ids: list[UUID] | None = None
    client_id: UUID | None = None
    client_role: str | None = None
    # Источник, склеенный через «/».
    source: str | None = None
    extension: str | None = None
    after: IndexPosition | None = None
    limit: int


class IndexEntry(BaseModel):
    """Индексная запись в ответе поиска: только поля, которые нужны сервису доступа."""

    file_id: UUID
    name: str
    extension: str
    metadata_path: str
    sha256: str
    added_at: AwareDatetime
    modified_at: AwareDatetime


class IndexPage(BaseModel):
    entries: list[IndexEntry]
    # Есть ли подходящие записи после последней в странице.
    more: bool


class Source(BaseModel):
    """Источник следующего уровня в списке источников."""

    name: str
    has_subsources: bool
    # Файлы непосредственно в источнике, без файлов подисточников.
    files: int


class SourceListing(BaseModel):
    # Есть ли файлы в переданном источнике или его подисточниках.
    exists: bool
    sources: list[Source]


class IndexStatus(BaseModel):
    """Пуст ли индекс и идет ли сейчас его построение сканированием."""

    empty: bool
    rebuilding: bool


class FileName(BaseModel):
    source: str
    name: str


class Conflicts(BaseModel):
    names_taken: list[FileName] = []
    files_locked: list[UUID] = []
    files_not_found: list[UUID] = []


class WrapperRefusedError(Exception):
    """Отказ примитива: условие не выполнено, ничего не изменено."""

    def __init__(
        self, reason: str, operation: Operation | None, conflicts: Conflicts | None
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.operation = operation
        self.conflicts = conflicts


class WrapperUnavailableError(Exception):
    """Обертка недоступна или ответила «хранилище недоступно». Действие не выполнено."""


class OperationNotFoundError(Exception):
    pass


class StorageRefusedError(Exception):
    """Хранилище отказало в действии, например файла по пути нет. Ничего не изменено."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class WrapperClient(ABC):
    @abstractmethod
    def issue_operation_id(self, operation_id: UUID, client_id: UUID, expires_at: datetime) -> None:
        """Записать выданный сервису-пользователю id изменяющей операции."""

    @abstractmethod
    def delete_expired_operation_ids(self) -> int:
        """Удалить выданные id, срок которых прошел по часам базы. Ответ — сколько удалено."""

    @abstractmethod
    def create_operation(
        self,
        *,
        operation_id: UUID,
        type: OperationType,
        params: dict[str, Any],
        client_id: UUID,
        client_name: str,
        deadline: datetime,
        reserve_names: Collection[FileName] = (),
        lock_new_files: Collection[UUID] = (),
        lock_existing_files: Collection[UUID] = (),
        reserve_existing_names: bool = False,
    ) -> tuple[Operation, bool]:
        """Примитив 1. Второе значение — создана ли операция этим вызовом: повтор с тем же id
        возвращает существующую и ничего из своих параметров не применяет. С
        `reserve_existing_names` резервируются и имена файлов из `lock_existing_files`."""

    @abstractmethod
    def replace_tokens(
        self, operation_id: UUID, tokens: Collection[str] | Mapping[str, UUID]
    ) -> None:
        """Примитив 9: аннулировать токены операции и записать новые, только если она в
        `created`. Токены загрузки — списком, токены скачивания — с id файла каждого."""

    @abstractmethod
    def start_upload(self, token: str, deadline: datetime, limit: int) -> Operation:
        """Примитив 4: израсходовать токен и перевести его операцию из `created` в `uploading`
        с крайним сроком `deadline`, если у сервиса-пользователя идет меньше `limit` передач.
        Ответ — операция после перехода."""

    @abstractmethod
    def start_download(self, token: str, limit: int) -> DownloadStart:
        """Примитив 12: израсходовать токен скачивания, если файл есть в индексе, не
        заблокирован и у сервиса-пользователя идет меньше `limit` передач. Операция остается в
        `created`."""

    @abstractmethod
    def get_operation(self, operation_id: UUID) -> Operation: ...

    @abstractmethod
    def list_steps(self, operation_id: UUID) -> list[Step]: ...

    @abstractmethod
    def add_step(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
    ) -> Step:
        """Примитив 3. Повтор с тем же `step_id` и номером возвращает записанный шаг."""

    @abstractmethod
    def transition(self, operation: Operation, new_state: OperationState) -> Operation:
        """Примитив 2: compare-and-set из состояния и версии `operation` в `new_state`."""

    @abstractmethod
    def set_service_fields(self, operation: Operation, **fields: Any) -> Operation:
        """Примитив 10: изменить служебные поля, если операция все еще в своем состоянии.
        Состояние и версию не меняет."""

    @abstractmethod
    def select(
        self,
        states: Collection[OperationState],
        *,
        types: Collection[OperationType] | None = None,
        deadline_passed: bool = False,
        in_state_for: float | None = None,
        attempt_due_after: float | None = None,
        trash_cleaned: bool | None = None,
        limit: int | None = None,
    ) -> Batch:
        """Выборка порцией для периодических задач, самые давние первыми. Длительности — в
        секундах, время сравнивается по часам базы. Без `limit` — порция по умолчанию обертки."""

    @abstractmethod
    def complete(self, operation: Operation) -> Operation:
        """Примитив 5: compare-and-set в `completed` со снятием резервирований и блокировок."""

    @abstractmethod
    def roll_back(self, operation: Operation) -> Operation:
        """Примитив 6: compare-and-set в `rolled_back` со снятием резервирований, блокировок и
        токенов."""

    @abstractmethod
    def search_index(self, search: IndexSearch) -> IndexPage:
        """Индексные записи по условиям, страницей в порядке даты добавления, затем id файла."""

    @abstractmethod
    def find_locked(self, file_ids: Collection[UUID]) -> set[UUID]:
        """Те из `file_ids`, на которых стоит блокировка файла."""

    @abstractmethod
    def list_sources(self, source: str | None) -> SourceListing:
        """Источники следующего уровня под `source`, склеенным через «/», без него — верхнего."""

    @abstractmethod
    def index_status(self) -> IndexStatus:
        """Пуст ли индекс и идет ли сейчас его построение сканированием."""

    @abstractmethod
    def read(self, path: str) -> bytes:
        """Содержимое файла хранилища целиком. Файла нет — `StorageRefusedError`."""

    @abstractmethod
    def file_exists(self, path: str) -> bool:
        """Есть ли файл в хранилище."""

    @abstractmethod
    def clean_leftovers(self, partial_older_than: float) -> Leftovers:
        """Примитив 11: удалить недописанные файлы, не менявшиеся дольше `partial_older_than`
        секунд, и временные файлы операций в `completed` и `rolled_back`."""

    @abstractmethod
    def close(self) -> None:
        """Освободить соединения. Вызывается при остановке сервиса."""


class HttpWrapperClient(WrapperClient):
    # Ответы прокси и самой обертки, после которых действие не выполнено и его повторяют позже.
    _UNAVAILABLE_STATUSES = {502, 503, 504}

    def __init__(self, client: httpx.Client) -> None:
        # Адрес обертки задан в base_url клиента.
        self._client = client

    def _request(self, method: str, url: str, body: dict[str, Any] | None = None) -> httpx.Response:
        try:
            response = self._client.request(method, url, json=body)
        except httpx.TransportError as error:
            raise WrapperUnavailableError(f"wrapper is unreachable: {error}") from error
        if response.status_code in self._UNAVAILABLE_STATUSES:
            raise WrapperUnavailableError(f"wrapper answered {response.status_code}")
        if response.status_code == 404:
            raise OperationNotFoundError(url)
        if response.status_code == 409 and response.json().get("code") == "refused":
            refusal = response.json()
            operation, conflicts = refusal.get("operation"), refusal.get("conflicts")
            raise WrapperRefusedError(
                refusal["reason"],
                Operation.model_validate(operation) if operation else None,
                Conflicts.model_validate(conflicts) if conflicts else None,
            )
        if response.status_code == 409 and response.json().get("code") == "storage_refused":
            raise StorageRefusedError(response.json()["reason"])
        # Остальные ответы, кроме успешных, — ошибка в коде вызывающего: 500 и запись в лог.
        response.raise_for_status()
        return response

    def issue_operation_id(self, operation_id: UUID, client_id: UUID, expires_at: datetime) -> None:
        self._request(
            "POST",
            "/issued-ids",
            {
                "id": str(operation_id),
                "client_id": str(client_id),
                "expires_at": expires_at.isoformat(),
            },
        )

    def delete_expired_operation_ids(self) -> int:
        return self._request("POST", "/issued-ids/delete-expired").json()["deleted"]

    def create_operation(
        self,
        *,
        operation_id: UUID,
        type: OperationType,
        params: dict[str, Any],
        client_id: UUID,
        client_name: str,
        deadline: datetime,
        reserve_names: Collection[FileName] = (),
        lock_new_files: Collection[UUID] = (),
        lock_existing_files: Collection[UUID] = (),
        reserve_existing_names: bool = False,
    ) -> tuple[Operation, bool]:
        response = self._request(
            "POST",
            "/operations",
            {
                "id": str(operation_id),
                "type": type,
                "params": params,
                "client_id": str(client_id),
                "client_name": client_name,
                "deadline": deadline.isoformat(),
                "reserve_names": [name.model_dump() for name in reserve_names],
                "lock_new_files": [str(file_id) for file_id in lock_new_files],
                "lock_existing_files": [str(file_id) for file_id in lock_existing_files],
                "reserve_existing_names": reserve_existing_names,
            },
        )
        return Operation.model_validate(response.json()), response.status_code == 201

    def replace_tokens(
        self, operation_id: UUID, tokens: Collection[str] | Mapping[str, UUID]
    ) -> None:
        if isinstance(tokens, Mapping):
            tokens = [{"token": token, "file_id": str(file)} for token, file in tokens.items()]
        self._request("PUT", f"/operations/{operation_id}/tokens", {"tokens": list(tokens)})

    def start_upload(self, token: str, deadline: datetime, limit: int) -> Operation:
        body = {"token": token, "deadline": deadline.isoformat(), "limit": limit}
        return Operation.model_validate(self._request("POST", "/tokens/start-upload", body).json())

    def start_download(self, token: str, limit: int) -> DownloadStart:
        body = {"token": token, "limit": limit}
        response = self._request("POST", "/tokens/start-download", body)
        return DownloadStart.model_validate(response.json())

    def get_operation(self, operation_id: UUID) -> Operation:
        return Operation.model_validate(self._request("GET", f"/operations/{operation_id}").json())

    def list_steps(self, operation_id: UUID) -> list[Step]:
        response = self._request("GET", f"/operations/{operation_id}/steps")
        return [Step.model_validate(step) for step in response.json()]

    def add_step(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
    ) -> Step:
        response = self._request(
            "POST",
            f"/operations/{operation_id}/steps",
            {"id": str(step_id), "number": number, "expected_state": expected_state, "data": data},
        )
        return Step.model_validate(response.json())

    def transition(self, operation: Operation, new_state: OperationState) -> Operation:
        response = self._request(
            "POST",
            f"/operations/{operation.id}/transition",
            {
                "expected_state": operation.state,
                "expected_version": operation.version,
                "new_state": new_state,
            },
        )
        return Operation.model_validate(response.json())

    def set_service_fields(self, operation: Operation, **fields: Any) -> Operation:
        fields = {
            key: value.isoformat() if isinstance(value, datetime) else value
            for key, value in fields.items()
        }
        response = self._request(
            "POST",
            f"/operations/{operation.id}/service-fields",
            {"expected_state": operation.state, "fields": fields},
        )
        return Operation.model_validate(response.json())

    def select(
        self,
        states: Collection[OperationState],
        *,
        types: Collection[OperationType] | None = None,
        deadline_passed: bool = False,
        in_state_for: float | None = None,
        attempt_due_after: float | None = None,
        trash_cleaned: bool | None = None,
        limit: int | None = None,
    ) -> Batch:
        conditions = {
            "states": list(states),
            "types": list(types) if types is not None else None,
            "deadline_passed": deadline_passed,
            "in_state_for": in_state_for,
            "attempt_due_after": attempt_due_after,
            "trash_cleaned": trash_cleaned,
            "limit": limit,
        }
        body = {key: value for key, value in conditions.items() if value is not None}
        return Batch.model_validate(self._request("POST", "/operations/select", body).json())

    def complete(self, operation: Operation) -> Operation:
        return self._finish(operation, "complete")

    def roll_back(self, operation: Operation) -> Operation:
        return self._finish(operation, "roll-back")

    def _finish(self, operation: Operation, action: str) -> Operation:
        response = self._request(
            "POST",
            f"/operations/{operation.id}/{action}",
            {"expected_state": operation.state, "expected_version": operation.version},
        )
        return Operation.model_validate(response.json())

    def search_index(self, search: IndexSearch) -> IndexPage:
        body = search.model_dump(mode="json", exclude_none=True)
        return IndexPage.model_validate(self._request("POST", "/index/search", body).json())

    def find_locked(self, file_ids: Collection[UUID]) -> set[UUID]:
        body = {"file_ids": [str(file_id) for file_id in file_ids]}
        response = self._request("POST", "/file-locks/check", body)
        return {UUID(file_id) for file_id in response.json()["locked"]}

    def list_sources(self, source: str | None) -> SourceListing:
        response = self._request("POST", "/index/sources", {"source": source})
        return SourceListing.model_validate(response.json())

    def index_status(self) -> IndexStatus:
        return IndexStatus.model_validate(self._request("GET", "/index/status").json())

    def read(self, path: str) -> bytes:
        return self._request("POST", "/storage/read", {"path": path}).content

    def file_exists(self, path: str) -> bool:
        return self._request("POST", "/storage/file-info", {"path": path}).json()["exists"]

    def clean_leftovers(self, partial_older_than: float) -> Leftovers:
        body = {"partial_older_than": partial_older_than}
        response = self._request("POST", "/storage/clean-leftovers", body)
        return Leftovers.model_validate(response.json())

    def close(self) -> None:
        self._client.close()
