from enum import StrEnum


class StorageRefusal(StrEnum):
    PATH_NOT_FOUND = "path_not_found"
    PATH_EXISTS = "path_exists"
    INVALID_PATH = "invalid_path"


class StorageUnavailableError(Exception):
    """Хранилище не может выполнить вызов по причине, не связанной с содержанием запроса."""


class StorageRefusedError(Exception):
    """Отказ по содержанию запроса: пути нет, путь занят, путь недопустим. Хранилище не изменено."""

    def __init__(self, reason: StorageRefusal) -> None:
        super().__init__(reason)
        self.reason = reason
