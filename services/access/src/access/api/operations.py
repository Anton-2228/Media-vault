"""Внешний API для сервисов-пользователей. Запросы приходят через gateway, который уже
проверил bearer-token и поставил заголовки сервиса-пользователя."""

from uuid import UUID

from fastapi import APIRouter, Response, status

from access.api.dependencies import (
    ClientDependency,
    QueriesDependency,
    ServiceDependency,
    SettingsDependency,
)
from access.api.schemas import (
    DownloadFile,
    DownloadResponse,
    IssuedIdResponse,
    OperationResponse,
    OperationStatusResponse,
    UploadResponse,
)
from access.operations import (
    DeletionRequest,
    MetadataChangeRequest,
    ReplacementRequest,
    Upload,
    UploadRequest,
)
from access.queries import (
    DownloadRequest,
    MetadataPage,
    MetadataQueryRequest,
    SourceListingPage,
    SourceListingRequest,
)
from access.settings import Settings

router = APIRouter()


@router.post("/operation-ids", status_code=status.HTTP_201_CREATED)
def issue_operation_id(client: ClientDependency, service: ServiceDependency) -> IssuedIdResponse:
    operation_id, expires_at = service.issue_id(client)
    return IssuedIdResponse(operation_id=operation_id, expires_at=expires_at)


@router.post("/uploads")
def create_upload(
    body: UploadRequest,
    client: ClientDependency,
    service: ServiceDependency,
    settings: SettingsDependency,
    response: Response,
) -> UploadResponse:
    return _upload_response(service.create_upload(client, body), settings, response)


@router.post("/replacements")
def create_replacement(
    body: ReplacementRequest,
    client: ClientDependency,
    service: ServiceDependency,
    settings: SettingsDependency,
    response: Response,
) -> UploadResponse:
    return _upload_response(service.create_replacement(client, body), settings, response)


def _upload_response(upload: Upload, settings: Settings, response: Response) -> UploadResponse:
    if upload.created:
        response.status_code = status.HTTP_201_CREATED
    issued = upload.token is not None
    return UploadResponse(
        operation_id=upload.operation.id,
        state=upload.operation.state,
        upload_token=upload.token,
        upload_url=settings.upload_url if issued else None,
        # ttl токена — крайний срок «создана»: повтор создания его не продлевает.
        expires_at=upload.operation.deadline if issued else None,
    )


@router.post("/metadata-changes")
def create_metadata_change(
    body: MetadataChangeRequest,
    client: ClientDependency,
    service: ServiceDependency,
    response: Response,
) -> OperationResponse:
    operation, created = service.create_metadata_change(client, body)
    if created:
        response.status_code = status.HTTP_201_CREATED
    return OperationResponse(operation_id=operation.id, type=operation.type, state=operation.state)


@router.post("/deletions")
def create_deletion(
    body: DeletionRequest,
    client: ClientDependency,
    service: ServiceDependency,
    response: Response,
) -> OperationResponse:
    operation, created = service.create_deletion(client, body)
    if created:
        response.status_code = status.HTTP_201_CREATED
    return OperationResponse(operation_id=operation.id, type=operation.type, state=operation.state)


@router.post("/downloads", status_code=status.HTTP_201_CREATED)
def create_download(
    body: DownloadRequest,
    client: ClientDependency,
    queries: QueriesDependency,
    settings: SettingsDependency,
) -> DownloadResponse:
    download = queries.create_download(client, body)
    return DownloadResponse(
        operation_id=download.operation.id,
        files=[
            DownloadFile(file_id=file_id, download_token=token, download_url=settings.download_url)
            for file_id, token in download.tokens.items()
        ],
        expires_at=download.operation.deadline,
    )


@router.post("/metadata-queries")
def query_metadata(
    body: MetadataQueryRequest, client: ClientDependency, queries: QueriesDependency
) -> MetadataPage:
    return queries.query_metadata(client, body)


@router.post("/source-listings")
def list_sources(
    body: SourceListingRequest, client: ClientDependency, queries: QueriesDependency
) -> SourceListingPage:
    return queries.list_sources(client, body)


@router.get("/operations/{operation_id}")
def get_operation(
    operation_id: UUID, client: ClientDependency, service: ServiceDependency
) -> OperationStatusResponse:
    operation = service.get(client, operation_id)
    return OperationStatusResponse(
        operation_id=operation.id,
        type=operation.type,
        state=operation.state,
        failure=service.failure(operation),
    )
