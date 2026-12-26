import asyncio
import contextlib
import errno
import os
import shutil
import stat
import time
from collections.abc import AsyncIterable, AsyncIterator, Callable
from pathlib import Path
from typing import IO, Any
from uuid import uuid4

from wrapper.storage.errors import StorageRefusal, StorageRefusedError, StorageUnavailableError
from wrapper.storage.interface import Storage

CHUNK_SIZE = 1024 * 1024
# Недописанные файлы лежат здесь до переименования в конечный путь. Директория в том же корне,
# поэтому переименование не копирует данные, а в директориях хранилища не остается мусора.
PARTIAL_DIRECTORY = ".partial"


class LocalDiskStorage(Storage):
    """Хранилище на локальном диске: для разработки и тестов.

    Корень сервис не создает: его отсутствие — «хранилище недоступно», иначе при неподключенном
    диске файлы молча легли бы не туда. Директории внутри корня создаются по мере надобности.
    """

    def __init__(self, root: Path) -> None:
        self._root = root

    async def size(self, path: str) -> int | None:
        def size() -> int | None:
            try:
                info = (self._root / path).stat()
            except FileNotFoundError:
                return None
            # Директория — не файл: Seafile на ее путь тоже отвечает «файла нет».
            return info.st_size if stat.S_ISREG(info.st_mode) else None

        return await self._run(size)

    async def read(self, path: str) -> AsyncIterator[bytes]:
        return self._chunks(await self._run(open, self._root / path, "rb"))

    async def _chunks(self, file: IO[bytes]) -> AsyncIterator[bytes]:
        try:
            while chunk := await self._run(file.read, CHUNK_SIZE):
                yield chunk
        finally:
            file.close()

    async def write(self, path: str, chunks: AsyncIterable[bytes]) -> None:
        partial = self._root / PARTIAL_DIRECTORY / uuid4().hex
        await self._run(partial.parent.mkdir, exist_ok=True)
        try:
            with await self._run(open, partial, "wb") as file:
                async for chunk in chunks:
                    await self._run(file.write, chunk)
                await self._run(_flush_to_disk, file)
            await self._run(_replace, partial, self._root / path)
        except BaseException:
            # Оборванная запись не оставляет ни конечного файла, ни недописанного.
            with contextlib.suppress(OSError):
                partial.unlink(missing_ok=True)
            raise

    async def move(self, source: str, target: str) -> None:
        await self._run(_move, self._root / source, self._root / target)

    async def delete_file(self, path: str) -> None:
        await self._run((self._root / path).unlink, missing_ok=True)

    async def delete_directory(self, path: str) -> None:
        def delete_directory() -> None:
            with contextlib.suppress(FileNotFoundError):
                shutil.rmtree(self._root / path)

        await self._run(delete_directory)

    async def list_directory(self, path: str) -> list[str]:
        def list_directory() -> list[str]:
            try:
                return [entry.name for entry in (self._root / path).iterdir()]
            except FileNotFoundError:
                return []

        return await self._run(list_directory)

    async def list_files(self, path: str) -> list[str]:
        def list_files() -> list[str]:
            directory = self._root / path
            if not directory.is_dir():
                return []
            files: list[str] = []
            for current, _, names in os.walk(directory):
                current_path = Path(current)
                for name in names:
                    files.append((current_path / name).relative_to(self._root).as_posix())
            return sorted(files)

        return await self._run(list_files)

    async def delete_partial_files(self, older_than: float) -> int:
        def delete_partial_files() -> int:
            directory = self._root / PARTIAL_DIRECTORY
            if not directory.is_dir():
                return 0
            # Время изменения ставят часы этой же машины, поэтому сравнивается с ними.
            cutoff = time.time() - older_than
            deleted = 0
            for partial in directory.iterdir():
                # Файл, который запись только что переименовала в конечный путь, уже не здесь.
                with contextlib.suppress(FileNotFoundError):
                    if partial.stat().st_mtime < cutoff:
                        partial.unlink()
                        deleted += 1
            return deleted

        return await self._run(delete_partial_files)

    async def _run[T](self, function: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        """Выполнить блокирующий вызов в потоке и перевести ошибки ОС в ответы модуля."""
        return await asyncio.to_thread(self._translate_errors, function, *args, **kwargs)

    def _translate_errors[T](self, function: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        if not self._root.is_dir():
            raise StorageUnavailableError(f"storage root {self._root} is not a directory")
        try:
            return function(*args, **kwargs)
        except FileNotFoundError as error:
            raise StorageRefusedError(StorageRefusal.PATH_NOT_FOUND) from error
        except FileExistsError as error:
            raise StorageRefusedError(StorageRefusal.PATH_EXISTS) from error
        except (IsADirectoryError, NotADirectoryError) as error:
            raise StorageRefusedError(StorageRefusal.INVALID_PATH) from error
        except OSError as error:
            if error.errno == errno.ENAMETOOLONG:
                raise StorageRefusedError(StorageRefusal.INVALID_PATH) from error
            raise StorageUnavailableError(str(error)) from error


def _flush_to_disk(file: IO[bytes]) -> None:
    # Без fsync после сбоя питания по конечному пути мог бы оказаться пустой файл.
    file.flush()
    os.fsync(file.fileno())


def _remove_empty_directories(path: Path) -> None:
    """Убрать директорию, которая осталась от источника без файлов, вместе с пустыми вложенными.
    `os.rmdir` удаляет только пустую, поэтому файлы и директории с ними не затрагиваются."""
    for directory, _, _ in os.walk(path, topdown=False):
        with contextlib.suppress(OSError):
            os.rmdir(directory)


def _replace(partial: Path, target: Path) -> None:
    _remove_empty_directories(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    os.replace(partial, target)


def _move(source: Path, target: Path) -> None:
    if not stat.S_ISREG(source.stat().st_mode):
        raise IsADirectoryError(source)
    # Проверка и переименование не атомарны, и os.rename молча заменил бы файл, появившийся
    # между ними. Чужой файл там появиться не может: имя зарезервировано, файл заблокирован.
    # Второй исполнитель того же шага упрется в уже перемещенный source.
    _remove_empty_directories(target)
    if target.exists():
        raise FileExistsError(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    os.rename(source, target)
