"""Индексные записи: изменение индекса и запись шага одной транзакцией (примитив 7), поиск."""

import logging
from uuid import UUID

from fastapi import APIRouter, Response, status

from wrapper.api.dependencies import DatabaseDependency
from wrapper.api.schemas import DeleteIndexEntryRequest, UpsertIndexEntryRequest
from wrapper.database.dto import HistoryEntryDTO, IndexPage, IndexSearch, StepDTO

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("/operations/{operation_id}/index-entries")
async def upsert_index_entry(
    operation_id: UUID,
    body: UpsertIndexEntryRequest,
    database: DatabaseDependency,
    response: Response,
) -> StepDTO:
    step, recorded = await database.upsert_index_entry(
        operation_id,
        step_id=body.step.id,
        number=body.step.number,
        expected_state=body.step.expected_state,
        data=body.step.data,
        entry=body.entry,
        history=[
            HistoryEntryDTO(file_id=body.entry.file_id, **row.model_dump()) for row in body.history
        ],
    )
    if recorded:
        response.status_code = status.HTTP_201_CREATED
        logger.info(
            "index entry set",
            extra={
                "operation_id": operation_id,
                "step_number": step.number,
                "file_id": body.entry.file_id,
            },
        )
    return step


@router.post("/operations/{operation_id}/index-entries/delete")
async def delete_index_entry(
    operation_id: UUID,
    body: DeleteIndexEntryRequest,
    database: DatabaseDependency,
    response: Response,
) -> StepDTO:
    step, recorded = await database.delete_index_entry(
        operation_id,
        step_id=body.step.id,
        number=body.step.number,
        expected_state=body.step.expected_state,
        data=body.step.data,
        file_id=body.file_id,
    )
    if recorded:
        response.status_code = status.HTTP_201_CREATED
        logger.info(
            "index entry deleted",
            extra={
                "operation_id": operation_id,
                "step_number": step.number,
                "file_id": body.file_id,
            },
        )
    return step


@router.post("/index/search")
async def search_index(body: IndexSearch, database: DatabaseDependency) -> IndexPage:
    return await database.search_index(body)
