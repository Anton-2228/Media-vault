import logging
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request, Response, status

from wrapper.api.schemas import AddStepRequest, CreateOperationRequest, TransitionRequest
from wrapper.database.dto import OperationDTO, StepDTO
from wrapper.database.interface import Database

logger = logging.getLogger(__name__)
router = APIRouter()


def get_database(request: Request) -> Database:
    return request.app.state.database


DatabaseDependency = Annotated[Database, Depends(get_database)]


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
