from typing import Any
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, field_validator

from wrapper.database.dto import FileName, OperationState, OperationType


class CreateOperationRequest(BaseModel):
    id: UUID
    type: OperationType
    params: dict[str, Any] = {}
    client_id: UUID
    client_name: str = Field(min_length=1)
    deadline: AwareDatetime
    reserve_names: list[FileName] = []
    lock_new_files: list[UUID] = []
    lock_existing_files: list[UUID] = []


class IssueIdRequest(BaseModel):
    id: UUID
    client_id: UUID
    expires_at: AwareDatetime


class CompareAndSetRequest(BaseModel):
    expected_state: OperationState
    expected_version: int


class TransitionRequest(CompareAndSetRequest):
    new_state: OperationState

    @field_validator("new_state")
    @classmethod
    def not_a_releasing_state(cls, state: OperationState) -> OperationState:
        # Эти состояния снимают резервирования и блокировки, а перевод их не снимает.
        if state in (OperationState.COMPLETED, OperationState.ROLLED_BACK):
            raise ValueError(f"{state} is reached only through /complete or /roll-back")
        return state


class AddStepRequest(BaseModel):
    id: UUID
    number: int = Field(ge=1)
    expected_state: OperationState
    data: dict[str, Any] = {}
