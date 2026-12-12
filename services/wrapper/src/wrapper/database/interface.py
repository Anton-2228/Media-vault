from abc import ABC, abstractmethod
from collections.abc import Collection
from datetime import datetime
from typing import Any
from uuid import UUID

from wrapper.database.dto import (
    FileName,
    IssuedIdDTO,
    OperationDTO,
    OperationState,
    OperationType,
    StepDTO,
)


class Database(ABC):
    """Модуль базы данных сервиса-обертки.

    Каждый метод — одна транзакция. Метод бросает `PrimitiveRefusedError`, если его условие
    не выполнено, `OperationNotFoundError`, если операции нет, и `DatabaseUnavailableError`,
    если база не может выполнить вызов.
    """

    @abstractmethod
    async def close(self) -> None:
        """Освободить соединения. Вызывается при остановке сервиса."""

    @abstractmethod
    async def issue_operation_id(
        self, *, operation_id: UUID, client_id: UUID, expires_at: datetime
    ) -> tuple[IssuedIdDTO, bool]:
        """Записать id изменяющей операции, выданный сервису-пользователю.

        Возвращает запись и признак, создал ли ее этот вызов. Повтор с тем же id возвращает
        существующую запись.
        """

    @abstractmethod
    async def delete_expired_operation_ids(self) -> int:
        """Удалить просроченные выданные id. Возвращает, сколько удалено."""

    @abstractmethod
    async def create_operation(
        self,
        *,
        operation_id: UUID,
        type: OperationType,
        params: dict[str, Any],
        client_id: UUID,
        client_name: str,
        deadline: datetime,
        reserve_names: Collection[FileName] = (),
        lock_new_files: Collection[UUID] = (),
        lock_existing_files: Collection[UUID] = (),
    ) -> tuple[OperationDTO, bool]:
        """Примитив 1: создать операцию в состоянии `created` с ее резервированиями и блокировками.

        Изменяющая операция расходует id, выданный этому сервису-пользователю. После вставок
        проверяется по индексу, что резервируемых имен в нем нет, а `lock_existing_files` в нем
        есть. При любом отказе не остается ни одной строки, а выданный id остается в силе.

        Возвращает операцию и признак, создал ли ее этот вызов. Повтор с id операции того же
        сервиса-пользователя возвращает эту операцию и ничего не проверяет.
        """

    @abstractmethod
    async def get_operation(self, operation_id: UUID) -> OperationDTO: ...

    @abstractmethod
    async def list_steps(self, operation_id: UUID) -> list[StepDTO]:
        """Шаги операции по возрастанию номера."""

    @abstractmethod
    async def transition(
        self,
        operation_id: UUID,
        *,
        expected_state: OperationState,
        expected_version: int,
        new_state: OperationState,
    ) -> OperationDTO:
        """Compare-and-set состояния. Тем же действием записывает момент перехода."""

    @abstractmethod
    async def add_step(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
    ) -> tuple[StepDTO, bool]:
        """Добавить шаг, если операция в `expected_state`, а `number` — следующий по порядку.

        Возвращает шаг и признак, записал ли его этот вызов. Повтор с тем же id шага
        возвращает записанный шаг.
        """

    @abstractmethod
    async def complete_operation(
        self, operation_id: UUID, *, expected_state: OperationState, expected_version: int
    ) -> OperationDTO:
        """Примитив 5: перевод в `completed` и снятие резервирований и блокировок операции."""

    @abstractmethod
    async def roll_back_operation(
        self, operation_id: UUID, *, expected_state: OperationState, expected_version: int
    ) -> OperationDTO:
        """Примитив 6: снятие резервирований и блокировок операции и перевод в `rolled_back`."""
