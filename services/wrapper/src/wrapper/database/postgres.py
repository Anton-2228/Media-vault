import hashlib
from collections.abc import AsyncIterator, Collection, Mapping
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import delete, exists, func, or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from wrapper.database.dto import (
    ClientRole,
    CreationConflicts,
    DownloadStart,
    FileName,
    HistoryEntryDTO,
    IndexEntryDTO,
    IndexPage,
    IndexSearch,
    IndexStatusDTO,
    IssuedIdDTO,
    OperationBatch,
    OperationDTO,
    OperationSelection,
    OperationState,
    OperationType,
    ServiceFields,
    SourceDTO,
    SourceListing,
    StepDTO,
)
from wrapper.database.errors import (
    DatabaseUnavailableError,
    OperationNotFoundError,
    PrimitiveRefusedError,
    RefusalReason,
)
from wrapper.database.interface import Database
from wrapper.database.mappers import (
    IndexEntryMapper,
    IndexStateMapper,
    IssuedIdMapper,
    OperationMapper,
    StepMapper,
)
from wrapper.database.models import (
    FileLockModel,
    HistoryEntryModel,
    IndexEntryModel,
    IndexStateModel,
    IssuedIdModel,
    NameReservationModel,
    OperationModel,
    StepModel,
    TokenModel,
)
from wrapper.database.state_machine import allowed_types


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

    async def issue_operation_id(
        self, *, operation_id: UUID, client_id: UUID, expires_at: datetime
    ) -> tuple[IssuedIdDTO, bool]:
        statement = (
            insert(IssuedIdModel)
            .values(id=operation_id, client_id=client_id, expires_at=expires_at)
            .on_conflict_do_nothing(index_elements=[IssuedIdModel.id])
            .returning(IssuedIdModel)
        )
        async with self._transaction() as session:
            issued = (await session.scalars(statement)).one_or_none()
            if issued is not None:
                return IssuedIdMapper.to_dto(issued), True
            # None: между вставкой и чтением id успела израсходовать созданная операция.
            existing = await session.get(IssuedIdModel, operation_id)
            if existing is None or existing.client_id != client_id:
                raise PrimitiveRefusedError(operation_id, RefusalReason.ID_TAKEN, None)
            return IssuedIdMapper.to_dto(existing), False

    async def delete_expired_operation_ids(self) -> int:
        statement = delete(IssuedIdModel).where(IssuedIdModel.expires_at <= func.now())
        async with self._transaction() as session:
            return (await session.execute(statement)).rowcount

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
        reserve_existing_names: bool = False,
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
        # Исключение внутри транзакции откатывает ее целиком: при отказе не остается ни
        # операции, ни резервирований, ни блокировок, а выданный id возвращается в таблицу.
        async with self._transaction() as session:
            # Разделяемая блокировка не мешает одновременным операциям, но выстраивается с
            # началом сканирования, которое берет FOR UPDATE.
            state = await session.get(IndexStateModel, 1, with_for_update={"key_share": True})
            if state is not None and IndexStateMapper.to_dto(state).rebuilding:
                raise PrimitiveRefusedError(operation_id, RefusalReason.INDEX_REBUILDING, None)
            # Операция вставляется первой: одновременный повтор ждет на ее ключе и затем
            # возвращает созданную, а не упирается в уже израсходованный id.
            created = (await session.scalars(statement)).one_or_none()
            if created is None:
                existing = (
                    await session.scalars(
                        select(OperationModel).where(OperationModel.id == operation_id)
                    )
                ).one()
                if existing.client_id != client_id:
                    raise PrimitiveRefusedError(operation_id, RefusalReason.ID_TAKEN, None)
                return OperationMapper.to_dto(existing), False

            if type.mutating and not await self._consume_issued_id(
                session, operation_id, client_id
            ):
                raise PrimitiveRefusedError(operation_id, RefusalReason.ID_NOT_ISSUED, None)

            conflicts = await self._occupy(
                session,
                operation_id,
                set(reserve_names),
                set(lock_new_files) | set(lock_existing_files),
                set(lock_existing_files),
                reserve_existing_names,
            )
            if conflicts.names_taken or conflicts.files_locked or conflicts.files_not_found:
                raise PrimitiveRefusedError(operation_id, RefusalReason.CONFLICTS, None, conflicts)
            return OperationMapper.to_dto(created), True

    @staticmethod
    async def _consume_issued_id(
        session: AsyncSession, operation_id: UUID, client_id: UUID
    ) -> bool:
        consumed = await session.scalar(
            delete(IssuedIdModel)
            .where(
                IssuedIdModel.id == operation_id,
                IssuedIdModel.client_id == client_id,
                IssuedIdModel.expires_at > func.now(),
            )
            .returning(IssuedIdModel.id)
        )
        return consumed is not None

    @classmethod
    async def _occupy(
        cls,
        session: AsyncSession,
        operation_id: UUID,
        names: set[FileName],
        files: set[UUID],
        existing_files: set[UUID],
        reserve_existing_names: bool,
    ) -> CreationConflicts:
        """Вставить блокировки и резервирования, затем проверить их по индексу.

        Занятая строка не прерывает вставку, а пропускается, поэтому в ответ попадают все
        конфликты сразу. Строки вставляются в отсортированном порядке: две операции над
        пересекающимися наборами ждут друг друга в одном порядке и не попадают во взаимную
        блокировку.
        """
        locked: set[UUID] = set()
        if files:
            locked = set(
                await session.scalars(
                    insert(FileLockModel)
                    .values(
                        [
                            {"file_id": file_id, "operation_id": operation_id}
                            for file_id in sorted(files)
                        ]
                    )
                    .on_conflict_do_nothing()
                    .returning(FileLockModel.file_id)
                )
            )

        # Проверки по индексу идут после вставок, а не до них (раздел «ОПЕРАЦИИ»): имя
        # попадает в индекс только у операции, которая держит его резервирование, а
        # индексную запись удаляет только операция, которая держит блокировку файла.
        indexed_files = {
            file_id: FileName(source=source, name=name)
            for file_id, source, name in await session.execute(
                select(IndexEntryModel.file_id, IndexEntryModel.source, IndexEntryModel.name).where(
                    IndexEntryModel.file_id.in_(existing_files & locked)
                )
            )
        }
        # Имена удаляемых файлов: в индексе они и должны быть, поэтому по нему не проверяются.
        existing_names = set(indexed_files.values()) if reserve_existing_names else set()
        names = names | existing_names

        reserved: set[FileName] = set()
        if names:
            rows = await session.execute(
                insert(NameReservationModel)
                .values(
                    [
                        {"source": name.source, "name": name.name, "operation_id": operation_id}
                        for name in sorted(names, key=lambda name: (name.source, name.name))
                    ]
                )
                .on_conflict_do_nothing()
                .returning(NameReservationModel.source, NameReservationModel.name)
            )
            reserved = {FileName(source=source, name=name) for source, name in rows}

        new_names = reserved - existing_names
        indexed_names = {
            FileName(source=source, name=name)
            for source, name in await session.execute(
                select(IndexEntryModel.source, IndexEntryModel.name).where(
                    tuple_(IndexEntryModel.source, IndexEntryModel.name).in_(
                        [(name.source, name.name) for name in new_names]
                    )
                )
            )
        }
        for name in new_names:
            indexed_names |= await cls._path_conflicts(session, name)
        return CreationConflicts(
            names_taken=sorted(
                (names - reserved) | indexed_names, key=lambda name: (name.source, name.name)
            ),
            files_locked=sorted(files - locked),
            files_not_found=sorted((existing_files & locked) - indexed_files.keys()),
        )

    @staticmethod
    async def _path_conflicts(session: AsyncSession, new: FileName) -> set[FileName]:
        """Файл, с которым новый не уживется в дереве директорий хранилища, или пустое множество.

        Один путь не может быть и файлом, и директорией. Мешает файл на месте директории из
        источника нового и любой файл в источнике, который совпадает с путем нового или лежит
        под ним. Так же в `metadata/`, где файл называется «<имя>.json».

        Две одновременные загрузки могут пройти проверку обе: строк друг друга они еще не видят.
        Тогда одной из них откажет хранилище, и она откатится.
        """
        elements = new.source.split("/")
        above = [("/".join(elements[:i]), elements[i]) for i in range(1, len(elements))]
        above += [(source, name.removesuffix(".json")) for source, name in above]
        path = f"{new.source}/{new.name}"
        conflicts: set[FileName] = set()
        for model in (IndexEntryModel, NameReservationModel):
            row = (
                await session.execute(
                    select(model.source, model.name)
                    .where(
                        or_(
                            tuple_(model.source, model.name).in_(above),
                            model.source.in_([path, f"{path}.json"]),
                            model.source.startswith(f"{path}/", autoescape=True),
                            model.source.startswith(f"{path}.json/", autoescape=True),
                        )
                    )
                    .limit(1)
                )
            ).first()
            if row is not None:
                conflicts.add(FileName(source=row.source, name=row.name))
        return conflicts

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
        async with self._transaction() as session:
            return await self._compare_and_set(
                session, operation_id, expected_state, expected_version, new_state
            )

    async def set_service_fields(
        self, operation_id: UUID, *, expected_state: OperationState, fields: ServiceFields
    ) -> OperationDTO:
        statement = (
            update(OperationModel)
            .where(OperationModel.id == operation_id, OperationModel.state == expected_state)
            .values(fields.model_dump(exclude_unset=True))
            .returning(OperationModel)
        )
        async with self._transaction() as session:
            updated = (await session.scalars(statement)).one_or_none()
            if updated is not None:
                return OperationMapper.to_dto(updated)
            actual = OperationMapper.to_dto(await self._get(session, operation_id))
            raise PrimitiveRefusedError(operation_id, RefusalReason.STATE_MISMATCH, actual)

    async def select_operations(self, selection: OperationSelection) -> OperationBatch:
        now = func.now()
        conditions = [OperationModel.state.in_(selection.states)]
        if selection.types is not None:
            conditions.append(OperationModel.type.in_(selection.types))
        if selection.deadline_passed:
            conditions.append(OperationModel.deadline <= now)
        if selection.in_state_for is not None:
            conditions.append(OperationModel.state_changed_at <= now - selection.in_state_for)
        if selection.attempt_due_after is not None:
            first_attempt = OperationModel.state_changed_at + selection.attempt_due_after
            conditions.append(func.coalesce(OperationModel.next_attempt_at, first_attempt) <= now)
        if selection.trash_cleaned is not None:
            conditions.append(OperationModel.trash_cleaned == selection.trash_cleaned)
        # shortcut: завершенные операции копятся, и выборка неочищенных корзин читает их все;
        # частичный индекс понадобится, когда шаг 7.5а задаст срок хранения операций.
        async with self._transaction() as session:
            total = await session.scalar(
                select(func.count()).select_from(OperationModel).where(*conditions)
            )
            operations = await session.scalars(
                select(OperationModel)
                .where(*conditions)
                .order_by(OperationModel.state_changed_at, OperationModel.id)
                .limit(selection.limit)
            )
            return OperationBatch(
                total=total, operations=[OperationMapper.to_dto(model) for model in operations]
            )

    async def search_index(self, search: IndexSearch) -> IndexPage:
        index = IndexEntryModel
        conditions = []
        if search.file_ids is not None:
            conditions.append(index.file_id.in_(search.file_ids))
        if search.client_id is not None:
            in_history = (
                select(HistoryEntryModel.file_id)
                .where(
                    HistoryEntryModel.file_id == index.file_id,
                    HistoryEntryModel.client_id == search.client_id,
                )
                .exists()
            )
            conditions.append(
                {
                    ClientRole.ANY: in_history,
                    ClientRole.ADDED: index.added_by == search.client_id,
                    ClientRole.LAST_MODIFIED: index.modified_by == search.client_id,
                }[search.client_role]
            )
        if search.source is not None:
            # Префикс с «/»: подисточники «a/b» подходят, а «a/bc» — нет.
            conditions.append(
                or_(
                    index.source == search.source,
                    index.source.startswith(f"{search.source}/", autoescape=True),
                )
            )
        if search.extension is not None:
            conditions.append(func.lower(index.extension) == func.lower(search.extension))
        if search.after is not None:
            conditions.append(
                tuple_(index.added_at, index.file_id)
                > tuple_(search.after.added_at, search.after.file_id)
            )
        # Одна лишняя запись говорит, есть ли следующая страница.
        statement = (
            select(index)
            .where(*conditions)
            .order_by(index.added_at, index.file_id)
            .limit(search.limit + 1)
        )
        async with self._transaction() as session:
            found = [IndexEntryMapper.to_dto(entry) for entry in await session.scalars(statement)]
        return IndexPage(entries=found[: search.limit], more=len(found) > search.limit)

    async def find_locked(self, file_ids: Collection[UUID]) -> list[UUID]:
        statement = select(FileLockModel.file_id).where(FileLockModel.file_id.in_(file_ids))
        async with self._transaction() as session:
            return list(await session.scalars(statement))

    async def list_sources(self, source: str | None) -> SourceListing:
        index = IndexEntryModel
        conditions = []
        # Остаток источника записи под переданным: его первый элемент — источник следующего уровня.
        rest = index.source
        if source is not None:
            prefix = f"{source}/"
            conditions.append(index.source.startswith(prefix, autoescape=True))
            rest = func.substr(index.source, len(prefix) + 1)
        nested = func.strpos(rest, "/") > 0
        child = func.split_part(rest, "/", 1)
        # shortcut: группировка читает все записи под источником, для корня — весь индекс;
        # если листинг корня станет медленным, нужен отдельный счетчик по источникам.
        statement = (
            select(child, func.bool_or(nested), func.count().filter(~nested))
            .where(*conditions)
            .group_by(child)
            .order_by(child)
        )
        async with self._transaction() as session:
            rows = (await session.execute(statement)).all()
            found = source is None or bool(rows)
            if not found:
                # Подисточников нет, но источник есть, если файлы лежат прямо в нем.
                found = await session.scalar(select(exists().where(index.source == source)))
        sources = [
            SourceDTO(name=name, has_subsources=deeper, files=files) for name, deeper, files in rows
        ]
        return SourceListing(exists=found, sources=sources)

    async def complete_operation(
        self, operation_id: UUID, *, expected_state: OperationState, expected_version: int
    ) -> OperationDTO:
        return await self._finish(
            operation_id, expected_state, expected_version, OperationState.COMPLETED
        )

    async def roll_back_operation(
        self, operation_id: UUID, *, expected_state: OperationState, expected_version: int
    ) -> OperationDTO:
        return await self._finish(
            operation_id, expected_state, expected_version, OperationState.ROLLED_BACK
        )

    async def _finish(
        self,
        operation_id: UUID,
        expected_state: OperationState,
        expected_version: int,
        new_state: OperationState,
    ) -> OperationDTO:
        """Перевести операцию в конечное состояние и снять ее резервирования и блокировки."""
        async with self._transaction() as session:
            operation = await self._compare_and_set(
                session, operation_id, expected_state, expected_version, new_state
            )
            # Токены аннулируют и откат, и завершение: к завершению они остаются только у
            # скачивания, в том числе израсходованные, по которым передача еще идет.
            for model in (NameReservationModel, FileLockModel, TokenModel):
                await session.execute(delete(model).where(model.operation_id == operation_id))
            return operation

    async def _compare_and_set(
        self,
        session: AsyncSession,
        operation_id: UUID,
        expected_state: OperationState,
        expected_version: int,
        new_state: OperationState,
        deadline: datetime | None = None,
    ) -> OperationDTO:
        """Compare-and-set состояния. `deadline`, если задан, записывается тем же запросом.

        Число повторных отправок и время следующей попытки относятся к состоянию, поэтому
        переход их сбрасывает. Число попыток отката остается.
        """
        statement = (
            update(OperationModel)
            .where(
                OperationModel.id == operation_id,
                OperationModel.state == expected_state,
                OperationModel.version == expected_version,
                OperationModel.type.in_(allowed_types(expected_state, new_state)),
            )
            .values(
                state=new_state,
                version=OperationModel.version + 1,
                state_changed_at=func.now(),
                resends=0,
                next_attempt_at=None,
                **({"deadline": deadline} if deadline is not None else {}),
            )
            .returning(OperationModel)
        )
        updated = (await session.scalars(statement)).one_or_none()
        if updated is not None:
            return OperationMapper.to_dto(updated)
        actual = OperationMapper.to_dto(await self._get(session, operation_id))
        # Недопустимый переход — ошибка вызывающего при любом состоянии, поэтому он первым.
        if actual.type not in allowed_types(expected_state, new_state):
            reason = RefusalReason.TRANSITION_NOT_ALLOWED
        elif actual.state != expected_state:
            reason = RefusalReason.STATE_MISMATCH
        else:
            reason = RefusalReason.VERSION_MISMATCH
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
            operation = await self._lock(session, operation_id)
            return await self._add_step(session, operation, step_id, number, expected_state, data)

    async def replace_tokens(self, operation_id: UUID, tokens: Mapping[str, UUID | None]) -> None:
        async with self._transaction() as session:
            # Блокировка строки операции: замена не разминется ни с проверкой токена, ни с
            # переводом состояния. Строки берутся в том же порядке, что и в start_upload.
            operation = await self._lock(session, operation_id)
            if operation.state != OperationState.CREATED:
                raise PrimitiveRefusedError(operation_id, RefusalReason.STATE_MISMATCH, operation)
            await session.execute(delete(TokenModel).where(TokenModel.operation_id == operation_id))
            if tokens:
                await session.execute(
                    insert(TokenModel).values(
                        [
                            {
                                "token_hash": _token_hash(token),
                                "operation_id": operation_id,
                                "file_id": file_id,
                            }
                            for token, file_id in tokens.items()
                        ]
                    )
                )

    async def start_upload(
        self, token: str, *, deadline: datetime, limit: int | None = None
    ) -> OperationDTO:
        token_hash = _token_hash(token)
        async with self._transaction() as session:
            operation_id = await session.scalar(
                select(TokenModel.operation_id).where(TokenModel.token_hash == token_hash)
            )
            if operation_id is None:
                raise PrimitiveRefusedError(None, RefusalReason.TOKEN_NOT_FOUND, None)
            locked = await self._lock_for_token(session, operation_id)
            operation = await self._compare_and_set(
                session,
                operation_id,
                OperationState.CREATED,
                locked.version,
                OperationState.UPLOADING,
                deadline,
            )
            # Токен, который после чтения выше израсходовала другая проверка или заменил
            # примитив 9, удалить уже нельзя: отказ откатывает и перевод.
            used = await session.scalar(
                delete(TokenModel)
                .where(TokenModel.token_hash == token_hash, TokenModel.operation_id == operation_id)
                .returning(TokenModel.token_hash)
            )
            if used is None:
                raise PrimitiveRefusedError(None, RefusalReason.TOKEN_NOT_FOUND, None)
            if limit is not None:
                await self._check_transfer_limit(session, locked, limit)
            return operation

    async def start_download(self, token: str, *, limit: int) -> DownloadStart:
        token_hash = _token_hash(token)
        unused = (TokenModel.token_hash == token_hash, TokenModel.used_at.is_(None))
        async with self._transaction() as session:
            found = (
                await session.execute(
                    select(TokenModel.operation_id, TokenModel.file_id).where(
                        *unused, TokenModel.file_id.is_not(None)
                    )
                )
            ).first()
            if found is None:
                raise PrimitiveRefusedError(None, RefusalReason.TOKEN_NOT_FOUND, None)
            operation = await self._lock_for_token(session, found.operation_id)
            if operation.state != OperationState.CREATED:
                raise PrimitiveRefusedError(operation.id, RefusalReason.STATE_MISMATCH, operation)
            # Одним запросом, то есть на один момент. Блокировка важнее отсутствия в индексе:
            # незавершенное удаление записи уже стерло, но откат их вернет.
            file_path, file_locked = (
                await session.execute(
                    select(
                        select(IndexEntryModel.file_path)
                        .where(IndexEntryModel.file_id == found.file_id)
                        .scalar_subquery(),
                        exists().where(FileLockModel.file_id == found.file_id),
                    )
                )
            ).one()
            if file_locked:
                raise PrimitiveRefusedError(operation.id, RefusalReason.FILE_LOCKED, operation)
            if file_path is None:
                raise PrimitiveRefusedError(operation.id, RefusalReason.FILE_NOT_FOUND, operation)
            # Тот же токен мог израсходовать одновременный вызов, пока этот ждал строку операции.
            used = await session.scalar(
                update(TokenModel)
                .where(*unused)
                .values(used_at=func.now())
                .returning(TokenModel.token_hash)
            )
            if used is None:
                raise PrimitiveRefusedError(None, RefusalReason.TOKEN_NOT_FOUND, None)
            await self._check_transfer_limit(session, operation, limit)
            return DownloadStart(operation=operation, file_id=found.file_id, file_path=file_path)

    async def finish_download(self, operation_id: UUID, file_id: UUID) -> None:
        statement = delete(TokenModel).where(
            TokenModel.operation_id == operation_id,
            TokenModel.file_id == file_id,
            TokenModel.used_at.is_not(None),
        )
        async with self._transaction() as session:
            await session.execute(statement)

    async def _lock_for_token(self, session: AsyncSession, operation_id: UUID) -> OperationDTO:
        """Заблокировать строку операции токена и отказать, если ttl токена прошел.

        Сначала строка операции, потом строка токена: тот же порядок, что в замене токенов и
        при откате, поэтому взаимной блокировки нет. ttl токена — крайний срок `created`:
        просроченный токен не действует и тогда, когда операцию еще не вывели из `created`.
        """
        locked = await self._lock(session, operation_id)
        if locked.deadline <= await session.scalar(select(func.now())):
            raise PrimitiveRefusedError(operation_id, RefusalReason.TOKEN_EXPIRED, locked)
        return locked

    @staticmethod
    async def _check_transfer_limit(
        session: AsyncSession, operation: OperationDTO, limit: int
    ) -> None:
        """Отказать, если вместе с передачей, занятой в этой транзакции, у сервиса-пользователя
        идет больше `limit` передач. Отказ откатывает и занятие.

        Идут загрузки — операции в `uploading` — и скачивания — израсходованные токены.
        Блокировка на сервис-пользователя держится до конца транзакции: одновременные проверки
        идут по очереди, и каждая считает уже закоммиченные передачи предыдущих.
        """
        client_id = operation.client_id
        # Совпадение ключей у двух сервисов-пользователей только ставит их проверки в очередь.
        key = int.from_bytes(client_id.bytes[:8], signed=True)
        await session.execute(select(func.pg_advisory_xact_lock(key)))
        uploads = (
            select(func.count())
            .select_from(OperationModel)
            .where(
                OperationModel.client_id == client_id,
                OperationModel.state == OperationState.UPLOADING,
            )
            .scalar_subquery()
        )
        downloads = (
            select(func.count())
            .select_from(TokenModel)
            .join(OperationModel)
            .where(OperationModel.client_id == client_id, TokenModel.used_at.is_not(None))
            .scalar_subquery()
        )
        if await session.scalar(select(uploads + downloads)) > limit:
            raise PrimitiveRefusedError(
                operation.id, RefusalReason.TRANSFER_LIMIT_REACHED, operation
            )

    async def check_file_action(
        self, operation_id: UUID, *, expected_state: OperationState, step_number: int | None
    ) -> OperationDTO:
        async with self._transaction() as session:
            operation = OperationMapper.to_dto(await self._get(session, operation_id))
            if operation.state != expected_state:
                raise PrimitiveRefusedError(operation_id, RefusalReason.STATE_MISMATCH, operation)
            if step_number is not None and step_number != await self._next_number(
                session, operation_id
            ):
                raise PrimitiveRefusedError(operation_id, RefusalReason.NUMBER_NOT_NEXT, operation)
            return operation

    async def upsert_index_entry(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
        entry: IndexEntryDTO,
        history: Collection[HistoryEntryDTO],
    ) -> tuple[StepDTO, bool]:
        async with self._transaction() as session:
            operation = await self._lock(session, operation_id)
            step, recorded = await self._add_step(
                session, operation, step_id, number, expected_state, data
            )
            if recorded:
                await self._set_index_entry(session, operation, entry, history)
            return step, recorded

    async def delete_index_entry(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
        file_id: UUID,
    ) -> tuple[StepDTO, bool]:
        async with self._transaction() as session:
            operation = await self._lock(session, operation_id)
            step, recorded = await self._add_step(
                session, operation, step_id, number, expected_state, data
            )
            if recorded:
                # Строки истории удаляет внешний ключ с ON DELETE CASCADE.
                await session.execute(
                    delete(IndexEntryModel).where(IndexEntryModel.file_id == file_id)
                )
            return step, recorded

    async def create_index_entry(
        self, *, entry: IndexEntryDTO, history: Collection[HistoryEntryDTO]
    ) -> tuple[IndexEntryDTO, bool]:
        statement = (
            insert(IndexEntryModel)
            .values(entry.model_dump())
            .on_conflict_do_nothing(index_elements=[IndexEntryModel.file_id])
            .returning(IndexEntryModel)
        )
        async with self._transaction() as session:
            try:
                created = (await session.scalars(statement)).one_or_none()
            except IntegrityError as error:
                if error.orig.diag.constraint_name != "uq_metadata_index_source_name":
                    raise
                raise PrimitiveRefusedError(None, RefusalReason.NAME_TAKEN, None) from error

            if created is None:
                existing = (
                    await session.scalars(
                        select(IndexEntryModel).where(IndexEntryModel.file_id == entry.file_id)
                    )
                ).one()
                if existing.source != entry.source or existing.name != entry.name:
                    raise PrimitiveRefusedError(None, RefusalReason.NAME_TAKEN, None)
                return IndexEntryMapper.to_dto(existing), False

            if history:
                await session.execute(
                    insert(HistoryEntryModel)
                    .values([row.model_dump() for row in history])
                    .on_conflict_do_nothing()
                )
            return IndexEntryMapper.to_dto(created), True

    async def clear_index(self) -> None:
        async with self._transaction() as session:
            # Строки истории удаляет внешний ключ с ON DELETE CASCADE.
            await session.execute(delete(IndexEntryModel))

    async def get_index_status(self) -> IndexStatusDTO:
        async with self._transaction() as session:
            return await self._index_status(session)

    async def start_index_rebuild(self, *, clear: bool = False) -> IndexStatusDTO:
        async with self._transaction() as session:
            state = await session.get(IndexStateModel, 1, with_for_update=True)
            state.rebuilding = True
            state.updated_at = func.now()
            if clear:
                await session.execute(delete(IndexEntryModel))
            await session.flush()
            await session.refresh(state)
            return await self._index_status(session)

    async def finish_index_rebuild(self) -> IndexStatusDTO:
        async with self._transaction() as session:
            state = await session.get(IndexStateModel, 1, with_for_update=True)
            state.rebuilding = False
            state.updated_at = func.now()
            await session.flush()
            await session.refresh(state)
            return await self._index_status(session)

    @staticmethod
    async def _index_status(session: AsyncSession) -> IndexStatusDTO:
        state = await session.get(IndexStateModel, 1)
        has_entries = await session.scalar(
            select(exists().where(IndexEntryModel.file_id.is_not(None)))
        )
        return IndexStatusDTO(
            empty=not has_entries,
            rebuilding=IndexStateMapper.to_dto(state).rebuilding if state is not None else False,
        )

    @staticmethod
    async def _set_index_entry(
        session: AsyncSession,
        operation: OperationDTO,
        entry: IndexEntryDTO,
        history: Collection[HistoryEntryDTO],
    ) -> None:
        values = entry.model_dump()
        try:
            await session.execute(
                insert(IndexEntryModel)
                .values(values)
                .on_conflict_do_update(
                    index_elements=[IndexEntryModel.file_id],
                    set_={key: value for key, value in values.items() if key != "file_id"},
                )
            )
        except IntegrityError as error:
            # Upsert снимает конфликт по id файла, но не по паре «источник + имя» другого файла.
            if error.orig.diag.constraint_name != "uq_metadata_index_source_name":
                raise
            raise PrimitiveRefusedError(
                operation.id, RefusalReason.NAME_TAKEN, operation
            ) from error

        await session.execute(
            delete(HistoryEntryModel).where(
                HistoryEntryModel.file_id == entry.file_id,
                HistoryEntryModel.operation_id.not_in([row.operation_id for row in history]),
            )
        )
        if history:
            # Строка истории идемпотентна по id операции: повтор не создает вторую.
            await session.execute(
                insert(HistoryEntryModel)
                .values([row.model_dump() for row in history])
                .on_conflict_do_nothing()
            )

    async def _lock(self, session: AsyncSession, operation_id: UUID) -> OperationDTO:
        """Прочитать операцию под блокировкой строки до конца транзакции.

        Блокировка делает проверки шага и запись под ним одним неделимым действием: между ними
        не пройдет ни перевод состояния, ни другой шаг. Одного внешнего ключа шага мало: его
        блокировка не мешает одновременному переводу состояния.
        """
        return OperationMapper.to_dto(await self._get(session, operation_id, lock=True))

    async def _add_step(
        self,
        session: AsyncSession,
        operation: OperationDTO,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
    ) -> tuple[StepDTO, bool]:
        """Записать шаг операции, заблокированной `_lock` в этой же транзакции."""
        recorded = await session.get(StepModel, step_id)
        if recorded is not None:
            if recorded.operation_id == operation.id and recorded.number == number:
                return StepMapper.to_dto(recorded), False
            raise PrimitiveRefusedError(operation.id, RefusalReason.STEP_ID_TAKEN, operation)

        if operation.state != expected_state:
            raise PrimitiveRefusedError(operation.id, RefusalReason.STATE_MISMATCH, operation)
        if number != await self._next_number(session, operation.id):
            raise PrimitiveRefusedError(operation.id, RefusalReason.NUMBER_NOT_NEXT, operation)

        step = StepModel(id=step_id, operation_id=operation.id, number=number, data=data)
        session.add(step)
        await session.flush()
        await session.refresh(step)
        return StepMapper.to_dto(step), True

    @staticmethod
    async def _next_number(session: AsyncSession, operation_id: UUID) -> int:
        last_number = await session.scalar(
            select(func.max(StepModel.number)).where(StepModel.operation_id == operation_id)
        )
        return (last_number or 0) + 1

    @staticmethod
    async def _get(
        session: AsyncSession, operation_id: UUID, *, lock: bool = False
    ) -> OperationModel:
        operation = await session.get(OperationModel, operation_id, with_for_update=lock)
        if operation is None:
            raise OperationNotFoundError(operation_id)
        return operation


def _token_hash(token: str) -> str:
    # Токен — случайная строка большой длины, поэтому соль не нужна.
    return hashlib.sha256(token.encode()).hexdigest()
