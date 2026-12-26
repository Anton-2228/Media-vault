"""Клиент сервиса-обертки над базой знаний.

Модели контракта здесь собственные: сервисы не импортируют код друг друга. Контракт задает
обертка, он описан в ее `README.md`, раздел «Контракты». Незнакомые поля ответов игнорируются.
"""

from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import closing
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
from pydantic import BaseModel


class OperationState(StrEnum):
    """Состояния, которые сервис обработки называет сам."""

    PROCESSING = "processing"
    PROCESSED = "processed"
    PROCESSING_FAILED = "processing_failed"
    ROLLING_BACK = "rolling_back"
    STEPS_ROLLED_BACK = "steps_rolled_back"
    COMPLETED = "completed"


class Operation(BaseModel):
    """Операция в ответах обертки. Тип и состояние — строки: обертка узнает о новых раньше."""

    id: UUID
    type: str
    state: str
    version: int
    params: dict[str, Any]
    client_id: UUID
    client_name: str
    state_changed_at: datetime


class Step(BaseModel):
    id: UUID
    number: int
    data: dict[str, Any]


class FileInfo(BaseModel):
    exists: bool
    size: int | None
    sha256: str | None


class IndexEntry(BaseModel):
    """Индексная запись из поиска по индексу: только поля, которые нужны этому сервису."""

    file_id: UUID
    extension: str
    file_path: str
    metadata_path: str


class IndexStatus(BaseModel):
    """Состояние индекса метаинформации (примитив 13 обертки)."""

    empty: bool
    rebuilding: bool


class WrapperRefusedError(Exception):
    """Отказ примитива: операция не в ожидаемом состоянии или шаг с этим номером уже записан.
    Ничего не изменено."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class StorageRefusedError(Exception):
    """Файловое хранилище отказало по содержанию запроса: файла нет, цель занята, путь не
    годится. Условие примитива при этом выполнено, ничего не изменено."""

    def __init__(self, reason: str) -> None:
        super().__init__(f"file storage refused: {reason}")
        self.reason = reason


class WrapperUnavailableError(Exception):
    """Обертка недоступна или ответила «хранилище недоступно». Действие не выполнено."""


class OperationNotFoundError(Exception):
    pass


class WrapperClient(ABC):
    """Файловые действия и записи шагов идут с ожидаемым состоянием и номером шага: обертка
    выполняет их, только если операция в этом состоянии и шаг с этим номером еще не записан."""

    @abstractmethod
    def get_operation(self, operation_id: UUID) -> Operation: ...

    @abstractmethod
    def list_steps(self, operation_id: UUID) -> list[Step]: ...

    @abstractmethod
    def add_step(
        self, operation_id: UUID, *, number: int, expected_state: str, data: dict[str, Any]
    ) -> Step:
        """Примитив 3."""

    @abstractmethod
    def transition(self, operation: Operation, new_state: OperationState) -> Operation:
        """Примитив 2: compare-and-set из состояния и версии `operation` в `new_state`."""

    @abstractmethod
    def file_info(self, path: str, *, sha256: bool = False) -> FileInfo:
        """Есть ли файл, его размер и, по запросу, хеш. Хеш считается чтением всего файла."""

    @abstractmethod
    def read(self, path: str) -> bytes:
        """Содержимое файла хранилища целиком. Файла нет — `StorageRefusedError`."""

    @abstractmethod
    def iter_content(self, path: str) -> Iterator[bytes]:
        """Содержимое файла частями. Файла нет — `StorageRefusedError`."""

    @abstractmethod
    def read_head(self, path: str, size: int) -> bytes:
        """Первые `size` байт файла, остальное не передается. Файла нет — `StorageRefusedError`."""

    @abstractmethod
    def find_index_entry(self, file_id: UUID) -> IndexEntry | None:
        """Индексная запись файла, `None` — файла в индексе нет."""

    @abstractmethod
    def move(
        self, operation_id: UUID, *, expected_state: str, step_number: int, source: str, target: str
    ) -> None:
        """Примитив 8. Никогда не перезаписывает: занятая цель — отказ хранилища."""

    @abstractmethod
    def write_json(
        self,
        operation_id: UUID,
        *,
        expected_state: str,
        step_number: int,
        path: str,
        content: dict[str, Any],
    ) -> None:
        """Примитив 8: атомарно записать json, заменив прежний."""

    @abstractmethod
    def delete_file(
        self, operation_id: UUID, *, expected_state: str, step_number: int, path: str
    ) -> None:
        """Примитив 8. Удалить то, чего уже нет, не ошибка."""

    @abstractmethod
    def delete_directory(
        self, operation_id: UUID, *, expected_state: str, step_number: int, path: str
    ) -> None:
        """Примитив 8: удалить директорию с содержимым. Удалить то, чего уже нет, не ошибка."""

    @abstractmethod
    def clean_trash(self, operation_id: UUID) -> None:
        """Удалить корзину операции, только если она в `completed`."""

    @abstractmethod
    def set_index_entry(
        self,
        operation_id: UUID,
        *,
        number: int,
        expected_state: str,
        data: dict[str, Any],
        entry: dict[str, Any],
        history: list[dict[str, Any]],
    ) -> Step:
        """Примитив 7: задать индексную запись и историю файла, записав шаг."""

    @abstractmethod
    def delete_index_entry(
        self,
        operation_id: UUID,
        *,
        number: int,
        expected_state: str,
        data: dict[str, Any],
        file_id: UUID,
    ) -> Step:
        """Примитив 7: удалить индексную запись с историей, записав шаг."""

    @abstractmethod
    def index_status(self) -> IndexStatus:
        """Состояние индекса: пуст ли он и идет ли построение сканированием."""

    @abstractmethod
    def start_index_rebuild(self, *, clear: bool = False) -> IndexStatus:
        """Примитив 13: включить признак построения индекса, с `clear` — очистить его."""

    @abstractmethod
    def finish_index_rebuild(self) -> IndexStatus:
        """Примитив 13: снять признак построения индекса."""

    @abstractmethod
    def list_metadata_files(self) -> list[str]:
        """Относительные пути всех `.json` файлов внутри `metadata/`."""

    @abstractmethod
    def create_index_entry(self, *, entry: dict[str, Any], history: list[dict[str, Any]]) -> bool:
        """Создать индексную запись и историю без операции и шага (сканирование). Возвращает
        `True`, если запись создана, и `False` при идемпотентном повторе."""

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
        self._check(response, url)
        return response

    def _check(self, response: httpx.Response, url: str) -> None:
        if response.status_code in self._UNAVAILABLE_STATUSES:
            raise WrapperUnavailableError(f"wrapper answered {response.status_code}")
        if response.status_code == 404:
            raise OperationNotFoundError(url)
        if response.status_code == 409:
            match response.json():
                case {"code": "refused", "reason": reason}:
                    raise WrapperRefusedError(reason)
                case {"code": "storage_refused", "reason": reason}:
                    raise StorageRefusedError(reason)
        # Остальные ответы, кроме успешных, — ошибка в коде вызывающего.
        response.raise_for_status()

    @staticmethod
    def _step(number: int, expected_state: str, data: dict[str, Any]) -> dict[str, Any]:
        # Id шага новый на каждую запись: после обрыва ответа задание прекращается, а повторное
        # увидит записанный шаг и продолжит со следующего.
        return {
            "id": str(uuid4()),
            "number": number,
            "expected_state": expected_state,
            "data": data,
        }

    def get_operation(self, operation_id: UUID) -> Operation:
        return Operation.model_validate(self._request("GET", f"/operations/{operation_id}").json())

    def list_steps(self, operation_id: UUID) -> list[Step]:
        response = self._request("GET", f"/operations/{operation_id}/steps")
        return [Step.model_validate(step) for step in response.json()]

    def add_step(
        self, operation_id: UUID, *, number: int, expected_state: str, data: dict[str, Any]
    ) -> Step:
        response = self._request(
            "POST", f"/operations/{operation_id}/steps", self._step(number, expected_state, data)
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

    def file_info(self, path: str, *, sha256: bool = False) -> FileInfo:
        response = self._request("POST", "/storage/file-info", {"path": path, "sha256": sha256})
        return FileInfo.model_validate(response.json())

    def read(self, path: str) -> bytes:
        return self._request("POST", "/storage/read", {"path": path}).content

    def iter_content(self, path: str) -> Iterator[bytes]:
        url = "/storage/read"
        try:
            with self._client.stream("POST", url, json={"path": path}) as response:
                if not response.is_success:
                    response.read()
                    self._check(response, url)
                yield from response.iter_bytes()
        except httpx.TransportError as error:
            raise WrapperUnavailableError(f"wrapper is unreachable: {error}") from error

    def read_head(self, path: str, size: int) -> bytes:
        head = b""
        with closing(self.iter_content(path)) as chunks:
            for chunk in chunks:
                head += chunk
                if len(head) >= size:
                    break
        return head[:size]

    def find_index_entry(self, file_id: UUID) -> IndexEntry | None:
        body = {"file_ids": [str(file_id)], "limit": 1}
        entries = self._request("POST", "/index/search", body).json()["entries"]
        return IndexEntry.model_validate(entries[0]) if entries else None

    def _file_action(
        self, operation_id: UUID, action: str, expected_state: str, step_number: int, **body: Any
    ) -> None:
        self._request(
            "POST",
            f"/operations/{operation_id}/files/{action}",
            {"expected_state": expected_state, "step_number": step_number} | body,
        )

    def move(
        self, operation_id: UUID, *, expected_state: str, step_number: int, source: str, target: str
    ) -> None:
        self._file_action(
            operation_id, "move", expected_state, step_number, source=source, target=target
        )

    def write_json(
        self,
        operation_id: UUID,
        *,
        expected_state: str,
        step_number: int,
        path: str,
        content: dict[str, Any],
    ) -> None:
        self._file_action(
            operation_id, "write-json", expected_state, step_number, path=path, content=content
        )

    def delete_file(
        self, operation_id: UUID, *, expected_state: str, step_number: int, path: str
    ) -> None:
        self._file_action(operation_id, "delete", expected_state, step_number, path=path)

    def delete_directory(
        self, operation_id: UUID, *, expected_state: str, step_number: int, path: str
    ) -> None:
        self._file_action(operation_id, "delete-directory", expected_state, step_number, path=path)

    def clean_trash(self, operation_id: UUID) -> None:
        self._request("POST", f"/operations/{operation_id}/clean-trash")

    def set_index_entry(
        self,
        operation_id: UUID,
        *,
        number: int,
        expected_state: str,
        data: dict[str, Any],
        entry: dict[str, Any],
        history: list[dict[str, Any]],
    ) -> Step:
        response = self._request(
            "POST",
            f"/operations/{operation_id}/index-entries",
            {"step": self._step(number, expected_state, data), "entry": entry, "history": history},
        )
        return Step.model_validate(response.json())

    def delete_index_entry(
        self,
        operation_id: UUID,
        *,
        number: int,
        expected_state: str,
        data: dict[str, Any],
        file_id: UUID,
    ) -> Step:
        response = self._request(
            "POST",
            f"/operations/{operation_id}/index-entries/delete",
            {"step": self._step(number, expected_state, data), "file_id": str(file_id)},
        )
        return Step.model_validate(response.json())

    def index_status(self) -> IndexStatus:
        return IndexStatus.model_validate(self._request("GET", "/index/status").json())

    def start_index_rebuild(self, *, clear: bool = False) -> IndexStatus:
        response = self._request("POST", "/index/rebuild/start", {"clear": clear})
        return IndexStatus.model_validate(response.json())

    def finish_index_rebuild(self) -> IndexStatus:
        return IndexStatus.model_validate(self._request("POST", "/index/rebuild/finish").json())

    def list_metadata_files(self) -> list[str]:
        return list(self._request("GET", "/storage/metadata-files").json()["paths"])

    def create_index_entry(self, *, entry: dict[str, Any], history: list[dict[str, Any]]) -> bool:
        response = self._request("POST", "/index/entries", {"entry": entry, "history": history})
        return response.status_code == 201

    def close(self) -> None:
        self._client.close()
