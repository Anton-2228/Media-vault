from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


class OperationType(StrEnum):
    UPLOAD = "upload"
    REPLACE = "replace"
    METADATA_CHANGE = "metadata_change"
    DELETE = "delete"
    DOWNLOAD = "download"
    METADATA_QUERY = "metadata_query"
    SOURCE_LISTING = "source_listing"

    @property
    def mutating(self) -> bool:
        """Изменяющая операция создается только с заранее выданным id."""
        return self in _MUTATING_TYPES


_MUTATING_TYPES = {
    OperationType.UPLOAD,
    OperationType.REPLACE,
    OperationType.METADATA_CHANGE,
    OperationType.DELETE,
}


class OperationState(StrEnum):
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


class OperationDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    type: OperationType
    state: OperationState
    version: int
    params: dict[str, Any]
    client_id: UUID
    client_name: str
    deadline: datetime
    state_changed_at: datetime
    attempts: int
    resends: int
    next_attempt_at: datetime | None
    trash_cleaned: bool
    created_at: datetime


class ServiceFields(BaseModel):
    """Служебные поля операции, которые ведет сервис доступа к файлам. Меняются только заданные."""

    attempts: int = Field(0, ge=0)
    resends: int = Field(0, ge=0)
    next_attempt_at: AwareDatetime | None = None
    trash_cleaned: bool = False

    @model_validator(mode="after")
    def something_to_change(self) -> ServiceFields:
        if not self.model_fields_set:
            raise ValueError("at least one field must be given")
        return self


class OperationSelection(BaseModel):
    """Условия выборки операций для периодических задач. Заданные условия действуют вместе.

    Время сравнивается по часам базы. Длительности — в секундах.
    """

    states: list[OperationState] = Field(min_length=1)
    types: list[OperationType] | None = None
    # Крайний срок текущего состояния прошел.
    deadline_passed: bool = False
    # С перехода в текущее состояние прошло не меньше этого.
    in_state_for: timedelta | None = None
    # Время следующей попытки наступило, а если оно не назначено — с перехода прошло столько.
    attempt_due_after: timedelta | None = None
    trash_cleaned: bool | None = None
    limit: int = Field(100, ge=1, le=1000)


class OperationBatch(BaseModel):
    """Порция выборки, самые давние по времени перехода первыми, и число всех подходящих."""

    total: int
    operations: list[OperationDTO]


class StepDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    operation_id: UUID
    number: int
    data: dict[str, Any]
    created_at: datetime


class IssuedIdDTO(BaseModel):
    """Id изменяющей операции, выданный сервису-пользователю заранее."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    client_id: UUID
    expires_at: datetime


class NameReservationDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    source: str
    name: str
    operation_id: UUID


class FileLockDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    file_id: UUID
    operation_id: UUID


class TokenDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    token_hash: str
    operation_id: UUID
    file_id: UUID | None
    used_at: datetime | None


class DownloadStart(BaseModel):
    """Израсходованный токен скачивания: операция и файл, который по нему отдается."""

    operation: OperationDTO
    file_id: UUID
    # Путь файла в хранилище из индексной записи.
    file_path: str


class IndexEntryDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    file_id: UUID
    source: str
    name: str
    extension: str
    file_path: str
    metadata_path: str
    size: int
    sha256: str
    added_by: UUID
    modified_by: UUID
    added_at: datetime
    modified_at: datetime


class ClientRole(StrEnum):
    """Как сервис-пользователь связан с файлом в фильтре поиска."""

    ANY = "any"  # встречается в истории
    ADDED = "added"  # первая запись истории
    LAST_MODIFIED = "last_modified"  # последняя запись истории


class IndexPosition(BaseModel):
    """Место записи в порядке выдачи поиска: дата добавления, затем id файла."""

    added_at: AwareDatetime
    file_id: UUID


class IndexSearch(BaseModel):
    """Условия поиска по индексу. Заданные условия действуют вместе, без условий подходят все."""

    file_ids: list[UUID] | None = Field(None, max_length=1000)
    client_id: UUID | None = None
    client_role: ClientRole = ClientRole.ANY
    # Источник, склеенный через «/»: подходят он сам и его подисточники.
    source: str | None = Field(None, min_length=1)
    # Без учета регистра. Пустая строка — файлы без расширения.
    extension: str | None = None
    # Выдача начинается после этой позиции.
    after: IndexPosition | None = None
    limit: int = Field(100, ge=1, le=1000)


class IndexPage(BaseModel):
    entries: list[IndexEntryDTO]
    # Есть ли подходящие записи после последней в странице.
    more: bool


class SourceDTO(BaseModel):
    """Источник следующего уровня: элемент источника и что под ним."""

    name: str
    has_subsources: bool
    # Файлы непосредственно в источнике, без файлов подисточников.
    files: int


class SourceListing(BaseModel):
    # Есть ли файлы в переданном источнике или его подисточниках. Корень есть всегда.
    exists: bool
    sources: list[SourceDTO]


class HistoryEntryDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    file_id: UUID
    operation_id: UUID
    change_type: str
    client_id: UUID
    changed_at: datetime


class IndexStateDTO(BaseModel):
    """Состояние построения индекса метаинформации."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    rebuilding: bool
    updated_at: datetime


class IndexStatusDTO(BaseModel):
    """Пуст ли индекс и идет ли сейчас его построение сканированием."""

    empty: bool
    rebuilding: bool


class FileName(BaseModel):
    """Источник в виде пути и имя файла с расширением: ключ и резервирования, и индекса."""

    model_config = ConfigDict(frozen=True)

    source: str = Field(min_length=1)
    name: str = Field(min_length=1)


class CreationConflicts(BaseModel):
    """Почему примитив создания не создал операцию: что занято, заблокировано, не найдено."""

    names_taken: list[FileName] = []
    files_locked: list[UUID] = []
    files_not_found: list[UUID] = []
