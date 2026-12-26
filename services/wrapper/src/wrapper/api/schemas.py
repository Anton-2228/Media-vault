from typing import Annotated, Any, Literal
from urllib.parse import unquote
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    Field,
    field_validator,
    model_validator,
)

from wrapper.database.dto import (
    FileName,
    IndexEntryDTO,
    OperationState,
    OperationType,
    ServiceFields,
)
from wrapper.storage.interface import FILE_STORAGE, TEMP, TOP_LEVEL_DIRECTORIES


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
    # Зарезервировать и имена файлов из `lock_existing_files`, как они записаны в индексе.
    reserve_existing_names: bool = False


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


class ServiceFieldsRequest(BaseModel):
    expected_state: OperationState
    fields: ServiceFields


class AddStepRequest(BaseModel):
    id: UUID
    number: int = Field(ge=1)
    expected_state: OperationState
    data: dict[str, Any] = {}


class BoundToken(BaseModel):
    token: str = Field(min_length=1)
    # Файл, который токен позволяет скачать. У токена загрузки файла нет.
    file_id: UUID | None = None


class ReplaceTokensRequest(BaseModel):
    # Строка — токен без файла, то же, что объект без `file_id`.
    tokens: list[Annotated[str, Field(min_length=1)] | BoundToken]

    def files(self) -> dict[str, UUID | None]:
        """Токен и файл, к которому он привязан."""
        bound = [BoundToken(token=t) if isinstance(t, str) else t for t in self.tokens]
        return {item.token: item.file_id for item in bound}


# Предел одновременных передач сервиса-пользователя задает сервис доступа к файлам.
TransferLimit = Annotated[int, Field(ge=1)]


class StartUploadRequest(BaseModel):
    token: str = Field(min_length=1)
    # Крайний срок состояния `uploading`: его считает сервис доступа к файлам.
    deadline: AwareDatetime
    # Без предела одновременные передачи не считаются.
    limit: TransferLimit | None = None


class StartDownloadRequest(BaseModel):
    token: str = Field(min_length=1)
    limit: TransferLimit


class TransferHeaders(BaseModel):
    """Заголовки, которые gateway ставит по ответу сервиса доступа на проверку токена.

    Значения берутся из операции; от сервиса-пользователя приходят только токен и тело.
    """

    x_operation_id: UUID
    # Путь в percent-кодировке UTF-8: в заголовке допустим только ASCII, а имя файла — нет.
    x_transfer_path: str

    @field_validator("x_transfer_path")
    @classmethod
    def decode_path(cls, path: str) -> str:
        return _inside_layout(unquote(path, errors="strict"))


class DownloadHeaders(TransferHeaders):
    x_transfer_action: Literal["download"]
    # Файл токена: по нему отмечается конец передачи и сообщается, о каком файле результат.
    x_transfer_file_id: UUID

    @model_validator(mode="after")
    def path_in_file_storage(self) -> DownloadHeaders:
        # Отдается только файл по пути из индексной записи, другой путь — ошибка конфигурации.
        if self.x_transfer_path.split("/")[0] != FILE_STORAGE:
            raise ValueError("download path must lie inside file_storage")
        return self


class UploadHeaders(TransferHeaders):
    x_transfer_action: Literal["upload"]
    x_transfer_size: int = Field(ge=0)
    x_transfer_sha256: str = Field(pattern="^[0-9a-fA-F]{64}$")

    @model_validator(mode="after")
    def path_of_this_operation(self) -> UploadHeaders:
        # Временный файл — temp/<id операции>/<имя>: другой путь — ошибка конфигурации.
        parts = self.x_transfer_path.split("/")
        if len(parts) != 3 or parts[:2] != [TEMP, str(self.x_operation_id)]:
            raise ValueError("upload path must be temp/<operation id>/<file name>")
        return self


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


class CleanLeftoversRequest(BaseModel):
    # Секунды без изменений, после которых недописанный файл брошен. Ноль удалил бы идущую запись.
    partial_older_than: float = Field(gt=0)


class LeftoversCleaned(BaseModel):
    partial_files: int
    temp_directories: int


class FileIdsRequest(BaseModel):
    # Столько же, сколько принимает поиск по индексу.
    file_ids: list[UUID] = Field(max_length=1000)


class LockedFiles(BaseModel):
    locked: list[UUID]


class SourceListingRequest(BaseModel):
    # Источник, склеенный через «/». Без него — источники верхнего уровня.
    source: str | None = Field(None, min_length=1)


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


class CreateIndexEntryRequest(BaseModel):
    """Индексная запись без операции и шага: используется при построении индекса сканированием."""

    entry: IndexEntryRequest
    history: list[HistoryRowRequest]


class StartRebuildRequest(BaseModel):
    clear: bool = False


class MetadataFiles(BaseModel):
    paths: list[str]
