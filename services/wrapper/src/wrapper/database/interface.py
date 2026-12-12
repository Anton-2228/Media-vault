from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any
from uuid import UUID

from wrapper.database.dto import OperationDTO, OperationState, OperationType, StepDTO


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
    async def create_operation(
        self,
        *,
        operation_id: UUID,
        type: OperationType,
        params: dict[str, Any],
        client_id: UUID,
        client_name: str,
        deadline: datetime,
    ) -> tuple[OperationDTO, bool]:
        """Создать операцию в состоянии `created`.

        Возвращает операцию и признак, создал ли ее этот вызов. Повтор с id операции того же
        сервиса-пользователя возвращает эту операцию.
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
