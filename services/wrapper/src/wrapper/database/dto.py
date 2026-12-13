from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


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
    next_attempt_at: datetime | None
    created_at: datetime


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


class HistoryEntryDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    file_id: UUID
    operation_id: UUID
    change_type: str
    client_id: UUID
    changed_at: datetime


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
