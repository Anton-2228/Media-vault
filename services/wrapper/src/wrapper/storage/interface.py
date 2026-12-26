import asyncio
import hashlib
from abc import ABC, abstractmethod
from collections.abc import AsyncIterable, AsyncIterator

# Директории верхнего уровня хранилища. Все они лежат в одном корне (в Seafile — в одной
# библиотеке), поэтому перемещение между ними не копирует данные.
FILE_STORAGE = "file_storage"
METADATA = "metadata"
TRASH = "trash"
TEMP = "temp"
TOP_LEVEL_DIRECTORIES = frozenset({FILE_STORAGE, METADATA, TRASH, TEMP})


class Storage(ABC):
    """Модуль файлового хранилища сервиса-обертки.

    Обещает только то, что выполнимо и на локальном диске, и в Seafile (выводы шага 1.3 в
    `services/seafile/README.md`). Путь — относительный путь от корня хранилища через "/", уже
    проверенный и в NFC. Метод бросает `StorageRefusedError` при отказе по содержанию запроса и
    `StorageUnavailableError`, если хранилище не может выполнить вызов.
    """

    @abstractmethod
    async def size(self, path: str) -> int | None:
        """Размер файла в байтах или None, если файла по пути нет. Дешевая операция."""

    @abstractmethod
    async def read(self, path: str) -> AsyncIterator[bytes]:
        """Открыть файл и вернуть поток его содержимого.

        Отсутствие файла обнаруживается при вызове, до первого куска потока.
        """

    async def sha256(self, path: str) -> str:
        """SHA-256 содержимого в шестнадцатеричной записи.

        Хранилища хеш не хранят, поэтому читается весь файл.
        """
        digest = hashlib.sha256()
        async for chunk in await self.read(path):
            await asyncio.to_thread(digest.update, chunk)
        return digest.hexdigest()

    @abstractmethod
    async def write(self, path: str, chunks: AsyncIterable[bytes]) -> None:
        """Записать поток по пути, заменив прежний файл. Длина потока заранее не нужна.

        Запись атомарна: по пути лежит либо прежнее содержимое, либо новое целиком. Исключение
        из потока отменяет запись. Недостающие директории создаются. Директория на месте файла,
        в которой нет ни одного файла, удаляется, с файлами — остается, и это отказ.
        """

    @abstractmethod
    async def move(self, source: str, target: str) -> None:
        """Переместить файл. Имя не меняется вместе с директорией: оно задано в `target`.

        Никогда не перезаписывает: занятый `target` — отказ `path_exists`, отсутствующий
        `source` — отказ `path_not_found`. Недостающие директории цели создаются. Директория на
        месте `target`, в которой нет ни одного файла, удаляется, с файлами — занимает его.
        """

    @abstractmethod
    async def delete_file(self, path: str) -> None:
        """Удалить файл. Удалить то, чего уже нет, не ошибка."""

    @abstractmethod
    async def delete_directory(self, path: str) -> None:
        """Удалить директорию со всем содержимым. Удалить то, чего уже нет, не ошибка."""

    @abstractmethod
    async def list_directory(self, path: str) -> list[str]:
        """Имена файлов и директорий, лежащих прямо в директории. Если ее нет — пустой список."""

    @abstractmethod
    async def list_files(self, path: str) -> list[str]:
        """Относительные пути всех файлов внутри директории `path`, рекурсивно, через «/».

        Пути отсчитываются от корня хранилища (начинаются с `path/`). Если директории нет —
        пустой список.
        """

    @abstractmethod
    async def delete_partial_files(self, older_than: float) -> int:
        """Удалить недописанные файлы, которые не менялись дольше `older_than` секунд.

        Их оставляет запись, прерванная падением процесса; идущая запись свой файл обновляет.
        Где они лежат, знает только реализация. Ответ — сколько удалено.
        """
