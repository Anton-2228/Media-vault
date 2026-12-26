"""Тесты модуля файлового хранилища, написанные против интерфейса `Storage`.

Шаг 7.2 запускает их же на Seafile: для этого фикстуры `storage` и `unavailable_storage`
получают вторую реализацию. Тесты, которые относятся только к локальному диску, — в конце.
"""

import hashlib
import os
import time
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from wrapper.storage.errors import StorageRefusal, StorageRefusedError, StorageUnavailableError
from wrapper.storage.interface import Storage
from wrapper.storage.local import PARTIAL_DIRECTORY, LocalDiskStorage

pytestmark = pytest.mark.anyio

FILE = "file_storage/telegram/chat/photo.jpg"
JSON = "metadata/telegram/chat/photo.jpg.json"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def storage(tmp_path: Path) -> Storage:
    return LocalDiskStorage(tmp_path)


@pytest.fixture
def unavailable_storage(tmp_path: Path) -> Storage:
    return LocalDiskStorage(tmp_path / "not-mounted")


async def stream(*chunks: bytes) -> AsyncIterator[bytes]:
    for chunk in chunks:
        yield chunk


async def broken_stream() -> AsyncIterator[bytes]:
    yield b"first part"
    raise ConnectionResetError("connection lost")


async def content(storage: Storage, path: str) -> bytes:
    return b"".join([chunk async for chunk in await storage.read(path)])


async def refusal(call) -> StorageRefusal:
    with pytest.raises(StorageRefusedError) as error:
        await call
    return error.value.reason


async def test_written_file_is_read_back_with_its_size_and_hash(storage: Storage):
    await storage.write(FILE, stream(b"photo ", b"bytes"))

    assert await content(storage, FILE) == b"photo bytes"
    assert await storage.size(FILE) == 11
    assert await storage.sha256(FILE) == hashlib.sha256(b"photo bytes").hexdigest()


async def test_missing_file_has_no_size_and_cannot_be_read(storage: Storage):
    assert await storage.size(FILE) is None
    assert await refusal(storage.read(FILE)) == StorageRefusal.PATH_NOT_FOUND


async def test_write_replaces_the_previous_content(storage: Storage):
    await storage.write(JSON, stream(b'{"version": 1}'))
    await storage.write(JSON, stream(b'{"version": 2}'))

    assert await content(storage, JSON) == b'{"version": 2}'


async def test_interrupted_write_leaves_no_file_at_the_path(storage: Storage):
    with pytest.raises(ConnectionResetError):
        await storage.write(JSON, broken_stream())

    assert await storage.size(JSON) is None


async def test_interrupted_write_keeps_the_previous_content(storage: Storage):
    await storage.write(JSON, stream(b'{"version": 1}'))

    with pytest.raises(ConnectionResetError):
        await storage.write(JSON, broken_stream())

    assert await content(storage, JSON) == b'{"version": 1}'


async def test_move_creates_the_target_directories_and_frees_the_source(storage: Storage):
    temporary = "temp/6f1c0b4e-0000-4000-8000-000000000000/photo.jpg"
    await storage.write(temporary, stream(b"photo"))

    await storage.move(temporary, FILE)

    assert await storage.size(temporary) is None
    assert await content(storage, FILE) == b"photo"


async def test_move_never_overwrites_the_target(storage: Storage):
    trash = "trash/6f1c0b4e-0000-4000-8000-000000000000/file_storage/telegram/chat/photo.jpg"
    await storage.write(FILE, stream(b"current"))
    await storage.write(trash, stream(b"previous"))

    assert await refusal(storage.move(trash, FILE)) == StorageRefusal.PATH_EXISTS
    assert await content(storage, FILE) == b"current"
    assert await content(storage, trash) == b"previous"


@pytest.mark.parametrize("action", ["move", "write"])
async def test_directory_without_files_gives_its_place_to_a_file(storage: Storage, action: str):
    # От источников «a/2024» и «a/2024/05/01» остались только директории.
    for path in ("file_storage/a/2024/x.jpg", "file_storage/a/2024/05/01/x.jpg"):
        await storage.write(path, stream(b"deleted"))
        await storage.move(path, f"trash/6f1c0b4e/{path}")

    if action == "write":
        await storage.write("file_storage/a/2024", stream(b"new"))
    else:
        await storage.write("temp/1/2024", stream(b"new"))
        await storage.move("temp/1/2024", "file_storage/a/2024")

    assert await content(storage, "file_storage/a/2024") == b"new"


async def test_directory_with_a_file_deep_inside_is_never_removed(storage: Storage):
    kept = "file_storage/a/2024/05/01/x.jpg"
    await storage.write(kept, stream(b"kept"))
    await storage.write("temp/1/2024", stream(b"new"))

    target = "file_storage/a/2024"
    assert await refusal(storage.move("temp/1/2024", target)) == StorageRefusal.PATH_EXISTS
    assert await refusal(storage.write(target, stream(b"new"))) == StorageRefusal.INVALID_PATH

    assert await content(storage, kept) == b"kept"
    assert await content(storage, "temp/1/2024") == b"new"


async def test_move_of_a_missing_file_is_refused(storage: Storage):
    target = "trash/6f1c0b4e-0000-4000-8000-000000000000/file_storage/photo.jpg"

    assert await refusal(storage.move(FILE, target)) == StorageRefusal.PATH_NOT_FOUND
    assert await storage.size(target) is None


async def test_deleting_a_file_twice_is_not_an_error(storage: Storage):
    await storage.write(FILE, stream(b"photo"))

    await storage.delete_file(FILE)
    await storage.delete_file(FILE)

    assert await storage.size(FILE) is None


async def test_directory_is_deleted_with_its_contents_and_twice_is_not_an_error(
    storage: Storage,
):
    trash = "trash/6f1c0b4e-0000-4000-8000-000000000000"
    await storage.write(f"{trash}/file_storage/a/photo.jpg", stream(b"photo"))
    await storage.write(f"{trash}/metadata/a/photo.jpg.json", stream(b"{}"))

    await storage.delete_directory(trash)
    await storage.delete_directory(trash)

    assert await storage.size(f"{trash}/file_storage/a/photo.jpg") is None
    assert await storage.size(f"{trash}/metadata/a/photo.jpg.json") is None


async def test_directory_lists_its_entries_and_a_missing_one_is_empty(storage: Storage):
    await storage.write("temp/a/photo.jpg", stream(b"photo"))
    await storage.write("temp/b/photo.jpg", stream(b"photo"))
    await storage.write("temp/top.jpg", stream(b"photo"))

    assert sorted(await storage.list_directory("temp")) == ["a", "b", "top.jpg"]
    assert await storage.list_directory("trash") == []


async def test_list_files_walks_nested_sources_and_ignores_other_roots(storage: Storage):
    assert await storage.list_files("metadata") == []

    await storage.write("metadata/a/one.jpg.json", stream(b"{}"))
    await storage.write("metadata/a/b/c/two.mp4.json", stream(b"{}"))
    await storage.write("metadata/top.txt.json", stream(b"{}"))
    await storage.write("file_storage/a/one.jpg", stream(b"bytes"))
    await storage.write("trash/op-1/metadata/a/old.jpg.json", stream(b"{}"))
    await storage.write("temp/op-2/incoming.jpg", stream(b"bytes"))

    assert await storage.list_files("metadata") == [
        "metadata/a/b/c/two.mp4.json",
        "metadata/a/one.jpg.json",
        "metadata/top.txt.json",
    ]


async def test_without_partial_files_nothing_is_deleted(storage: Storage):
    assert await storage.delete_partial_files(60) == 0


@pytest.mark.parametrize(
    "call",
    [
        lambda storage: storage.size(FILE),
        lambda storage: storage.read(FILE),
        lambda storage: storage.write(FILE, stream(b"photo")),
        lambda storage: storage.move(FILE, JSON),
        lambda storage: storage.delete_file(FILE),
        lambda storage: storage.delete_directory("trash/x"),
        lambda storage: storage.list_directory("temp"),
        lambda storage: storage.list_files("metadata"),
        lambda storage: storage.delete_partial_files(60),
    ],
    ids=[
        "size",
        "read",
        "write",
        "move",
        "delete_file",
        "delete_directory",
        "list_directory",
        "list_files",
        "delete_partial_files",
    ],
)
async def test_unavailable_storage_is_not_a_refusal(unavailable_storage: Storage, call):
    with pytest.raises(StorageUnavailableError):
        await call(unavailable_storage)


async def test_local_disk_leaves_no_partial_file_after_an_interrupted_write(tmp_path: Path):
    with pytest.raises(ConnectionResetError):
        await LocalDiskStorage(tmp_path).write(JSON, broken_stream())

    assert list((tmp_path / PARTIAL_DIRECTORY).iterdir()) == []


async def test_local_disk_deletes_only_partial_files_older_than_the_age(tmp_path: Path):
    partial = tmp_path / PARTIAL_DIRECTORY
    partial.mkdir()
    old, young = partial / "old", partial / "young"
    old.write_bytes(b"abandoned")
    young.write_bytes(b"being written")
    hour_ago = time.time() - 3600
    os.utime(old, (hour_ago, hour_ago))
    storage = LocalDiskStorage(tmp_path)

    assert await storage.delete_partial_files(60) == 1
    assert await storage.delete_partial_files(60) == 0
    assert list(partial.iterdir()) == [young]
