from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID

from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session, sessionmaker

from auth.database.dto import ApplicationDTO, ApplicationState
from auth.database.errors import (
    ApplicationNameTakenError,
    ApplicationNotFoundError,
    DatabaseUnavailableError,
)
from auth.database.interface import AuthDatabase
from auth.database.mappers import ApplicationMapper
from auth.database.models import ApplicationModel


class PostgresAuthDatabase(AuthDatabase):
    """Реализация модуля базы данных сервиса авторизации на PostgreSQL."""

    def __init__(self, url: str, connect_timeout: int = 5) -> None:
        self._engine = create_engine(
            url,
            pool_pre_ping=True,
            # Параметры запросов не попадают в тексты ошибок, а значит и в логи.
            hide_parameters=True,
            connect_args={"connect_timeout": connect_timeout},
        )
        self._sessions = sessionmaker(self._engine, expire_on_commit=False)

    def close(self) -> None:
        self._engine.dispose()

    @contextmanager
    def _transaction(self) -> Iterator[Session]:
        try:
            with self._sessions.begin() as session:
                yield session
        except (OperationalError, InterfaceError, PoolTimeoutError) as error:
            raise DatabaseUnavailableError(str(error)) from error

    def create_application(
        self, *, application_id: UUID, name: str, description: str
    ) -> ApplicationDTO:
        model = ApplicationModel(
            id=application_id,
            name=name,
            description=description,
            state=ApplicationState.PENDING,
            rejection_reason=None,
        )
        try:
            with self._transaction() as session:
                session.add(model)
                session.flush()
                session.refresh(model)
        except IntegrityError as error:
            diag = getattr(error.orig, "diag", None)
            if getattr(diag, "constraint_name", None) != "uq_applications_pending_name":
                raise
            raise ApplicationNameTakenError(name) from error
        return ApplicationMapper.to_dto(model)

    def get_application(self, application_id: UUID) -> ApplicationDTO:
        with self._transaction() as session:
            model = session.get(ApplicationModel, application_id)
        if model is None:
            raise ApplicationNotFoundError(application_id)
        return ApplicationMapper.to_dto(model)
