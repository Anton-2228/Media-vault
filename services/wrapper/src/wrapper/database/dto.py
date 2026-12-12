from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class OperationType(StrEnum):
    UPLOAD = "upload"
    REPLACE = "replace"
    METADATA_CHANGE = "metadata_change"
    DELETE = "delete"
    DOWNLOAD = "download"
    METADATA_QUERY = "metadata_query"
    SOURCE_LISTING = "source_listing"


class OperationState(StrEnum):
    CREATED = "created"
    UPLOADING = "uploading"
    PROCESSING = "processing"
    PROCESSED = "processed"
    PROCESSING_FAILED = "processing_failed"
    ROLLING_BACK = "rolling_back"
    STEPS_ROLLED_BACK = "steps_rolled_back"
    COMPLETED = "completed"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"
    NEEDS_INTERVENTION = "needs_intervention"


class OperationDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    type: OperationType
    state: OperationState
    version: int
    params: dict[str, Any]
    client_id: UUID
    client_name: str
    deadline: datetime
    state_changed_at: datetime
    attempts: int
    next_attempt_at: datetime | None
    created_at: datetime


class StepDTO(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    operation_id: UUID
    number: int
    data: dict[str, Any]
    created_at: datetime
