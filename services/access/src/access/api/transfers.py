"""Передачи файлов. Проверку токена вызывает gateway через ext_authz, результат передачи
присылает обертка. Заголовков сервиса-пользователя на этих маршрутах нет: bearer-token на
маршрутах передачи не проверяется, сервис-пользователь известен из операции."""

from typing import Annotated, Literal, Self
from urllib.parse import quote
from uuid import UUID

from fastapi import APIRouter, Header, Response, status
from pydantic import BaseModel, model_validator

from access.api.dependencies import TransfersDependency
from access.owner import TransferResult

router = APIRouter()


@router.put("/ext-authz/transfers/upload")
def check_upload_token(
    transfers: TransfersDependency,
    x_transfer_token: Annotated[str | None, Header()] = None,
    content_length: Annotated[int | None, Header()] = None,
) -> Response:
    operation = transfers.start_upload(x_transfer_token, content_length)
    # Gateway ставит эти заголовки в запрос к обертке вместо присланных сервисом-пользователем.
    return Response(
        headers={
            "X-Operation-Id": str(operation.id),
            "X-Transfer-Action": "upload",
            # Путь в percent-кодировке UTF-8: в заголовке допустим только ASCII.
            "X-Transfer-Path": quote(operation.params["temp_path"]),
            "X-Transfer-Size": str(operation.params["size"]),
            "X-Transfer-Sha256": operation.params["sha256"],
        }
    )


@router.get("/ext-authz/transfers/download")
def check_download_token(
    transfers: TransfersDependency, x_transfer_token: Annotated[str | None, Header()] = None
) -> Response:
    started = transfers.start_download(x_transfer_token)
    return Response(
        headers={
            "X-Operation-Id": str(started.operation.id),
            "X-Transfer-Action": "download",
            "X-Transfer-Path": quote(started.file_path),
            # По нему обертка отмечает конец передачи и сообщает, о каком файле результат.
            "X-Transfer-File-Id": str(started.file_id),
        }
    )


class TransferResultMessage(BaseModel):
    action: Literal["upload", "download"]
    result: TransferResult
    reason: str | None = None
    # Файл скачивания: передач у операции скачивания несколько.
    file_id: UUID | None = None

    @model_validator(mode="after")
    def download_names_its_file(self) -> Self:
        if self.action == "download" and self.file_id is None:
            raise ValueError("download result must name its file_id")
        return self


@router.post("/transfers/{operation_id}/result", status_code=status.HTTP_204_NO_CONTENT)
def record_transfer_result(
    operation_id: UUID, body: TransferResultMessage, transfers: TransfersDependency
) -> None:
    transfers.record_result(operation_id, body.action, body.result, body.reason, body.file_id)
