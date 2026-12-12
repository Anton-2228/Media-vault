from typing import Annotated, Any
from uuid import UUID

from pydantic import AfterValidator, AwareDatetime, BaseModel, Field, field_validator

from wrapper.database.dto import FileName, IndexEntryDTO, OperationState, OperationType
from wrapper.storage.interface import TOP_LEVEL_DIRECTORIES


def _inside_layout(path: str) -> str:
    """Путь внутри одной из директорий верхнего уровня, без выхода из нее.

    Источник и имя проверяет сервис доступа к файлам, но путь из ошибочного запроса не должен
    выйти за корень хранилища или затронуть директорию верхнего уровня целиком.
    """
    parts = path.split("/")
    if (
        len(parts) < 2
        or parts[0] not in TOP_LEVEL_DIRECTORIES
        or any(part in ("", ".", "..") for part in parts)
        or "\0" in path
    ):
        raise ValueError(f"path must lie inside one of {sorted(TOP_LEVEL_DIRECTORIES)}")
    return path


StoragePath = Annotated[str, AfterValidator(_inside_layout)]


class CreateOperationRequest(BaseModel):
    id: UUID
    type: OperationType
    params: dict[str, Any] = {}
    client_id: UUID
    client_name: str = Field(min_length=1)
    deadline: AwareDatetime
    reserve_names: list[FileName] = []
    lock_new_files: list[UUID] = []
    lock_existing_files: list[UUID] = []


class IssueIdRequest(BaseModel):
    id: UUID
    client_id: UUID
    expires_at: AwareDatetime


class CompareAndSetRequest(BaseModel):
    expected_state: OperationState
    expected_version: int


class TransitionRequest(CompareAndSetRequest):
    new_state: OperationState

    @field_validator("new_state")
    @classmethod
    def not_a_releasing_state(cls, state: OperationState) -> OperationState:
        # Эти состояния снимают резервирования и блокировки, а перевод их не снимает.
        if state in (OperationState.COMPLETED, OperationState.ROLLED_BACK):
            raise ValueError(f"{state} is reached only through /complete or /roll-back")
        return state


class AddStepRequest(BaseModel):
    id: UUID
    number: int = Field(ge=1)
    expected_state: OperationState
    data: dict[str, Any] = {}


class FileActionRequest(BaseModel):
    """Условие примитива 8: операция в `expected_state`, шаг `step_number` еще не записан."""

    expected_state: OperationState
    step_number: int = Field(ge=1)


class MoveRequest(FileActionRequest):
    source: StoragePath
    target: StoragePath


class WriteJsonRequest(FileActionRequest):
    path: StoragePath
    content: dict[str, Any]


class DeleteRequest(FileActionRequest):
    path: StoragePath


class PathRequest(BaseModel):
    path: StoragePath


class FileInfoRequest(PathRequest):
    sha256: bool = False


class FileInfo(BaseModel):
    exists: bool
    size: int | None
    sha256: str | None


class IndexEntryRequest(IndexEntryDTO):
    added_at: AwareDatetime
    modified_at: AwareDatetime


class HistoryRowRequest(BaseModel):
    operation_id: UUID
    change_type: str
    client_id: UUID
    changed_at: AwareDatetime


class UpsertIndexEntryRequest(BaseModel):
    step: AddStepRequest
    entry: IndexEntryRequest
    history: list[HistoryRowRequest]


class DeleteIndexEntryRequest(BaseModel):
    step: AddStepRequest
    file_id: UUID
