from typing import Any
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field

from wrapper.database.dto import OperationState, OperationType


class CreateOperationRequest(BaseModel):
    id: UUID
    type: OperationType
    params: dict[str, Any] = {}
    client_id: UUID
    client_name: str = Field(min_length=1)
    deadline: AwareDatetime


class TransitionRequest(BaseModel):
    expected_state: OperationState
    expected_version: int
    new_state: OperationState


class AddStepRequest(BaseModel):
    id: UUID
    number: int = Field(ge=1)
    expected_state: OperationState
    data: dict[str, Any] = {}
