from enum import StrEnum
from uuid import UUID

from wrapper.database.dto import CreationConflicts, OperationDTO


class RefusalReason(StrEnum):
    ID_TAKEN = "id_taken"
    STATE_MISMATCH = "state_mismatch"
    VERSION_MISMATCH = "version_mismatch"
    NUMBER_NOT_NEXT = "number_not_next"
    STEP_ID_TAKEN = "step_id_taken"
    ID_NOT_ISSUED = "id_not_issued"
    CONFLICTS = "conflicts"
    TRANSITION_NOT_ALLOWED = "transition_not_allowed"
    NAME_TAKEN = "name_taken"
    TOKEN_NOT_FOUND = "token_not_found"
    TOKEN_EXPIRED = "token_expired"
    FILE_NOT_FOUND = "file_not_found"
    FILE_LOCKED = "file_locked"
    TRANSFER_LIMIT_REACHED = "transfer_limit_reached"
    INDEX_REBUILDING = "index_rebuilding"


class DatabaseUnavailableError(Exception):
    """База недоступна или ответила ошибкой, не связанной с содержанием запроса."""


class OperationNotFoundError(Exception):
    def __init__(self, operation_id: UUID) -> None:
        super().__init__(f"operation {operation_id} not found")
        self.operation_id = operation_id


class PrimitiveRefusedError(Exception):
    """Примитив ничего не сделал, потому что его условие не выполнено.

    `operation` — фактическая операция, по которой вызывающий действует дальше. None, если
    вызывающему ее видеть нельзя (id принадлежит операции другого сервиса-пользователя) или
    ее нет (создание отклонено). `operation_id` и `operation` равны None, если по запросу
    операцию не найти (неизвестный токен). `conflicts` перечисляет причины отказа в создании
    операции.
    """

    def __init__(
        self,
        operation_id: UUID | None,
        reason: RefusalReason,
        operation: OperationDTO | None,
        conflicts: CreationConflicts | None = None,
    ) -> None:
        super().__init__(f"operation {operation_id}: {reason}")
        self.operation_id = operation_id
        self.reason = reason
        self.operation = operation
        self.conflicts = conflicts
