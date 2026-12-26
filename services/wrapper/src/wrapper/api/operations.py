import logging
from uuid import UUID

from fastapi import APIRouter, Response, status

from wrapper.api.dependencies import DatabaseDependency
from wrapper.api.schemas import (
    AddStepRequest,
    CompareAndSetRequest,
    CreateOperationRequest,
    IssueIdRequest,
    ReplaceTokensRequest,
    ServiceFieldsRequest,
    StartDownloadRequest,
    StartUploadRequest,
    TransitionRequest,
)
from wrapper.database.dto import (
    DownloadStart,
    IssuedIdDTO,
    OperationBatch,
    OperationDTO,
    OperationSelection,
    StepDTO,
)

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("/issued-ids")
async def issue_operation_id(
    body: IssueIdRequest, database: DatabaseDependency, response: Response
) -> IssuedIdDTO:
    issued, created = await database.issue_operation_id(
        operation_id=body.id, client_id=body.client_id, expires_at=body.expires_at
    )
    if created:
        response.status_code = status.HTTP_201_CREATED
        logger.info(
            "operation id issued", extra={"operation_id": issued.id, "client_id": issued.client_id}
        )
    return issued


@router.post("/issued-ids/delete-expired")
async def delete_expired_operation_ids(database: DatabaseDependency) -> dict[str, int]:
    deleted = await database.delete_expired_operation_ids()
    logger.info("expired operation ids deleted", extra={"deleted": deleted})
    return {"deleted": deleted}


@router.post("/operations")
async def create_operation(
    body: CreateOperationRequest, database: DatabaseDependency, response: Response
) -> OperationDTO:
    operation, created = await database.create_operation(
        operation_id=body.id,
        type=body.type,
        params=body.params,
        client_id=body.client_id,
        client_name=body.client_name,
        deadline=body.deadline,
        reserve_names=body.reserve_names,
        lock_new_files=body.lock_new_files,
        lock_existing_files=body.lock_existing_files,
        reserve_existing_names=body.reserve_existing_names,
    )
    if created:
        response.status_code = status.HTTP_201_CREATED
        logger.info(
            "operation created",
            extra={
                "operation_id": operation.id,
                "client_id": operation.client_id,
                "operation_type": operation.type,
            },
        )
    return operation


@router.post("/operations/select")
async def select_operations(
    body: OperationSelection, database: DatabaseDependency
) -> OperationBatch:
    return await database.select_operations(body)


@router.get("/operations/{operation_id}")
async def get_operation(operation_id: UUID, database: DatabaseDependency) -> OperationDTO:
    return await database.get_operation(operation_id)


@router.post("/operations/{operation_id}/transition")
async def transition(
    operation_id: UUID, body: TransitionRequest, database: DatabaseDependency
) -> OperationDTO:
    operation = await database.transition(
        operation_id,
        expected_state=body.expected_state,
        expected_version=body.expected_version,
        new_state=body.new_state,
    )
    logger.info(
        "operation state changed",
        extra={
            "operation_id": operation.id,
            "client_id": operation.client_id,
            "from_state": body.expected_state,
            "to_state": operation.state,
        },
    )
    return operation


@router.post("/operations/{operation_id}/service-fields")
async def set_service_fields(
    operation_id: UUID, body: ServiceFieldsRequest, database: DatabaseDependency
) -> OperationDTO:
    operation = await database.set_service_fields(
        operation_id, expected_state=body.expected_state, fields=body.fields
    )
    logger.info(
        "operation service fields changed",
        extra={
            "operation_id": operation.id,
            "client_id": operation.client_id,
            "fields": body.fields.model_dump(mode="json", exclude_unset=True),
        },
    )
    return operation


@router.post("/operations/{operation_id}/complete")
async def complete_operation(
    operation_id: UUID, body: CompareAndSetRequest, database: DatabaseDependency
) -> OperationDTO:
    operation = await database.complete_operation(
        operation_id, expected_state=body.expected_state, expected_version=body.expected_version
    )
    _log_finish(operation, body.expected_state)
    return operation


@router.post("/operations/{operation_id}/roll-back")
async def roll_back_operation(
    operation_id: UUID, body: CompareAndSetRequest, database: DatabaseDependency
) -> OperationDTO:
    operation = await database.roll_back_operation(
        operation_id, expected_state=body.expected_state, expected_version=body.expected_version
    )
    _log_finish(operation, body.expected_state)
    return operation


def _log_finish(operation: OperationDTO, from_state: str) -> None:
    logger.info(
        "operation finished, reservations and locks released",
        extra={
            "operation_id": operation.id,
            "client_id": operation.client_id,
            "from_state": from_state,
            "to_state": operation.state,
        },
    )


@router.put("/operations/{operation_id}/tokens", status_code=status.HTTP_204_NO_CONTENT)
async def replace_tokens(
    operation_id: UUID, body: ReplaceTokensRequest, database: DatabaseDependency
) -> None:
    await database.replace_tokens(operation_id, body.files())
    # Сами токены в лог не попадают.
    logger.info(
        "one-time tokens replaced", extra={"operation_id": operation_id, "count": len(body.tokens)}
    )


@router.post("/tokens/start-upload")
async def start_upload(body: StartUploadRequest, database: DatabaseDependency) -> OperationDTO:
    operation = await database.start_upload(body.token, deadline=body.deadline, limit=body.limit)
    logger.info(
        "upload token used, operation state changed",
        extra={
            "operation_id": operation.id,
            "client_id": operation.client_id,
            "from_state": "created",
            "to_state": operation.state,
        },
    )
    return operation


@router.post("/tokens/start-download")
async def start_download(body: StartDownloadRequest, database: DatabaseDependency) -> DownloadStart:
    started = await database.start_download(body.token, limit=body.limit)
    logger.info(
        "download token used",
        extra={
            "operation_id": started.operation.id,
            "client_id": started.operation.client_id,
            "file_id": started.file_id,
        },
    )
    return started


@router.get("/operations/{operation_id}/steps")
async def list_steps(operation_id: UUID, database: DatabaseDependency) -> list[StepDTO]:
    return await database.list_steps(operation_id)


@router.post("/operations/{operation_id}/steps")
async def add_step(
    operation_id: UUID, body: AddStepRequest, database: DatabaseDependency, response: Response
) -> StepDTO:
    step, recorded = await database.add_step(
        operation_id,
        step_id=body.id,
        number=body.number,
        expected_state=body.expected_state,
        data=body.data,
    )
    if recorded:
        response.status_code = status.HTTP_201_CREATED
        logger.info(
            "step recorded", extra={"operation_id": operation_id, "step_number": step.number}
        )
    return step
