"""Файловые действия шагов (примитив 8), очистка корзины и чтения хранилища.

Обертка только выполняет действие и отвечает, удалось ли оно. Идемпотентность шага (не
выполнено ли действие уже) проверяет сервис обработки файлов чтениями хранилища.
"""

import json
import logging
from collections.abc import AsyncIterator
from uuid import UUID

from fastapi import APIRouter, status
from fastapi.responses import StreamingResponse

from wrapper.api.dependencies import DatabaseDependency, StorageDependency
from wrapper.api.schemas import (
    DeleteRequest,
    FileActionRequest,
    FileInfo,
    FileInfoRequest,
    MoveRequest,
    PathRequest,
    WriteJsonRequest,
)
from wrapper.database.dto import OperationState
from wrapper.database.interface import Database
from wrapper.storage.interface import TRASH

logger = logging.getLogger(__name__)
router = APIRouter()


async def _check(database: Database, operation_id: UUID, body: FileActionRequest) -> None:
    # Непосредственно перед обращением к хранилищу: не дает выполнить действие по давно
    # устаревшему запросу. Атомарности с действием нет, ее заменяет идемпотентность шагов.
    await database.check_file_action(
        operation_id, expected_state=body.expected_state, step_number=body.step_number
    )


def _log(operation_id: UUID, body: FileActionRequest, action: str) -> None:
    logger.info(
        "file action performed",
        extra={"operation_id": operation_id, "step_number": body.step_number, "action": action},
    )


@router.post("/operations/{operation_id}/files/move", status_code=status.HTTP_204_NO_CONTENT)
async def move_file(
    operation_id: UUID, body: MoveRequest, database: DatabaseDependency, storage: StorageDependency
) -> None:
    await _check(database, operation_id, body)
    await storage.move(body.source, body.target)
    _log(operation_id, body, "move")


@router.post("/operations/{operation_id}/files/write-json", status_code=status.HTTP_204_NO_CONTENT)
async def write_json(
    operation_id: UUID,
    body: WriteJsonRequest,
    database: DatabaseDependency,
    storage: StorageDependency,
) -> None:
    # Одинаковое содержимое всегда дает одинаковые байты: повтор шага пишет тот же файл.
    content = json.dumps(body.content, ensure_ascii=False, indent=2).encode()

    async def chunks() -> AsyncIterator[bytes]:
        yield content

    await _check(database, operation_id, body)
    await storage.write(body.path, chunks())
    _log(operation_id, body, "write_json")


@router.post("/operations/{operation_id}/files/delete", status_code=status.HTTP_204_NO_CONTENT)
async def delete_file(
    operation_id: UUID,
    body: DeleteRequest,
    database: DatabaseDependency,
    storage: StorageDependency,
) -> None:
    await _check(database, operation_id, body)
    await storage.delete_file(body.path)
    _log(operation_id, body, "delete_file")


@router.post(
    "/operations/{operation_id}/files/delete-directory", status_code=status.HTTP_204_NO_CONTENT
)
async def delete_directory(
    operation_id: UUID,
    body: DeleteRequest,
    database: DatabaseDependency,
    storage: StorageDependency,
) -> None:
    await _check(database, operation_id, body)
    await storage.delete_directory(body.path)
    _log(operation_id, body, "delete_directory")


@router.post("/operations/{operation_id}/clean-trash", status_code=status.HTTP_204_NO_CONTENT)
async def clean_trash(
    operation_id: UUID, database: DatabaseDependency, storage: StorageDependency
) -> None:
    # Очистка шагом не является и проверяется только по состоянию «завершена».
    await database.check_file_action(
        operation_id, expected_state=OperationState.COMPLETED, step_number=None
    )
    await storage.delete_directory(f"{TRASH}/{operation_id}")
    logger.info("operation trash cleaned", extra={"operation_id": operation_id})


@router.post("/storage/file-info")
async def file_info(body: FileInfoRequest, storage: StorageDependency) -> FileInfo:
    size = await storage.size(body.path)
    if size is None:
        return FileInfo(exists=False, size=None, sha256=None)
    sha256 = await storage.sha256(body.path) if body.sha256 else None
    return FileInfo(exists=True, size=size, sha256=sha256)


@router.post("/storage/read")
async def read_file(body: PathRequest, storage: StorageDependency) -> StreamingResponse:
    return StreamingResponse(await storage.read(body.path), media_type="application/octet-stream")
