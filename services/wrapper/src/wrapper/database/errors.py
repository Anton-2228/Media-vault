from enum import StrEnum
from uuid import UUID

from wrapper.database.dto import OperationDTO


class RefusalReason(StrEnum):
    ID_TAKEN = "id_taken"
    STATE_MISMATCH = "state_mismatch"
    VERSION_MISMATCH = "version_mismatch"
    NUMBER_NOT_NEXT = "number_not_next"
    STEP_ID_TAKEN = "step_id_taken"


class DatabaseUnavailableError(Exception):
    """База недоступна или ответила ошибкой, не связанной с содержанием запроса."""


class OperationNotFoundError(Exception):
    def __init__(self, operation_id: UUID) -> None:
        super().__init__(f"operation {operation_id} not found")
        self.operation_id = operation_id


class PrimitiveRefusedError(Exception):
    """Примитив ничего не сделал, потому что его условие не выполнено.

    `operation` — фактическая операция, по которой вызывающий действует дальше. None, если
    вызывающему ее видеть нельзя (id принадлежит операции другого сервиса-пользователя).
    """

    def __init__(
        self, operation_id: UUID, reason: RefusalReason, operation: OperationDTO | None
    ) -> None:
        super().__init__(f"operation {operation_id}: {reason}")
        self.operation_id = operation_id
        self.reason = reason
        self.operation = operation
