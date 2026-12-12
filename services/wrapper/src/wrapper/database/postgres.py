from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from wrapper.database.dto import OperationDTO, OperationState, OperationType, StepDTO
from wrapper.database.errors import (
    DatabaseUnavailableError,
    OperationNotFoundError,
    PrimitiveRefusedError,
    RefusalReason,
)
from wrapper.database.interface import Database
from wrapper.database.mappers import OperationMapper, StepMapper
from wrapper.database.models import OperationModel, StepModel


class PostgresDatabase(Database):
    def __init__(self, url: str, connect_timeout: int = 5) -> None:
        self._engine = create_async_engine(
            url,
            pool_pre_ping=True,
            # Параметры запросов не попадают в тексты ошибок, а значит и в логи.
            hide_parameters=True,
            connect_args={"connect_timeout": connect_timeout},
        )
        self._sessions = async_sessionmaker(self._engine, expire_on_commit=False)

    async def close(self) -> None:
        await self._engine.dispose()

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncSession]:
        try:
            async with self._sessions.begin() as session:
                yield session
        except (OperationalError, InterfaceError, PoolTimeoutError) as error:
            raise DatabaseUnavailableError(str(error)) from error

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
        statement = (
            insert(OperationModel)
            .values(
                id=operation_id,
                type=type,
                state=OperationState.CREATED,
                version=1,
                params=params,
                client_id=client_id,
                client_name=client_name,
                deadline=deadline,
            )
            .on_conflict_do_nothing(index_elements=[OperationModel.id])
            .returning(OperationModel)
        )
        async with self._transaction() as session:
            created = (await session.scalars(statement)).one_or_none()
            if created is not None:
                return OperationMapper.to_dto(created), True
            existing = (
                await session.scalars(
                    select(OperationModel).where(OperationModel.id == operation_id)
                )
            ).one()
            if existing.client_id != client_id:
                raise PrimitiveRefusedError(operation_id, RefusalReason.ID_TAKEN, None)
            return OperationMapper.to_dto(existing), False

    async def get_operation(self, operation_id: UUID) -> OperationDTO:
        async with self._transaction() as session:
            return OperationMapper.to_dto(await self._get(session, operation_id))

    async def list_steps(self, operation_id: UUID) -> list[StepDTO]:
        async with self._transaction() as session:
            await self._get(session, operation_id)
            steps = await session.scalars(
                select(StepModel)
                .where(StepModel.operation_id == operation_id)
                .order_by(StepModel.number)
            )
            return [StepMapper.to_dto(step) for step in steps]

    async def transition(
        self,
        operation_id: UUID,
        *,
        expected_state: OperationState,
        expected_version: int,
        new_state: OperationState,
    ) -> OperationDTO:
        statement = (
            update(OperationModel)
            .where(
                OperationModel.id == operation_id,
                OperationModel.state == expected_state,
                OperationModel.version == expected_version,
            )
            .values(
                state=new_state,
                version=OperationModel.version + 1,
                state_changed_at=func.now(),
            )
            .returning(OperationModel)
        )
        async with self._transaction() as session:
            updated = (await session.scalars(statement)).one_or_none()
            if updated is not None:
                return OperationMapper.to_dto(updated)
            actual = OperationMapper.to_dto(await self._get(session, operation_id))
            reason = (
                RefusalReason.STATE_MISMATCH
                if actual.state != expected_state
                else RefusalReason.VERSION_MISMATCH
            )
            raise PrimitiveRefusedError(operation_id, reason, actual)

    async def add_step(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
    ) -> tuple[StepDTO, bool]:
        async with self._transaction() as session:
            # Блокировка строки делает проверки ниже и вставку одним неделимым действием:
            # между ними не пройдет ни перевод состояния, ни другой шаг. Одного внешнего
            # ключа мало: его блокировка не мешает одновременному переводу состояния.
            operation = OperationMapper.to_dto(await self._get(session, operation_id, lock=True))

            recorded = await session.get(StepModel, step_id)
            if recorded is not None:
                if recorded.operation_id == operation_id and recorded.number == number:
                    return StepMapper.to_dto(recorded), False
                raise PrimitiveRefusedError(operation_id, RefusalReason.STEP_ID_TAKEN, operation)

            if operation.state != expected_state:
                raise PrimitiveRefusedError(operation_id, RefusalReason.STATE_MISMATCH, operation)

            last_number = await session.scalar(
                select(func.max(StepModel.number)).where(StepModel.operation_id == operation_id)
            )
            if number != (last_number or 0) + 1:
                raise PrimitiveRefusedError(operation_id, RefusalReason.NUMBER_NOT_NEXT, operation)

            step = StepModel(id=step_id, operation_id=operation_id, number=number, data=data)
            session.add(step)
            await session.flush()
            await session.refresh(step)
            return StepMapper.to_dto(step), True

    @staticmethod
    async def _get(
        session: AsyncSession, operation_id: UUID, *, lock: bool = False
    ) -> OperationModel:
        operation = await session.get(OperationModel, operation_id, with_for_update=lock)
        if operation is None:
            raise OperationNotFoundError(operation_id)
        return operation
