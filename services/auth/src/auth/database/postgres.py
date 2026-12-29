from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID

from sqlalchemy import create_engine, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session, sessionmaker

from auth.database.dto import (
    AdminDTO,
    ApplicationDTO,
    ApplicationState,
    ClientDTO,
    ClientState,
    OutboxAction,
    OutboxOrderDTO,
    OutboxState,
    OutboxTarget,
)
from auth.database.errors import (
    ApplicationNameTakenError,
    ApplicationNotFoundError,
    ApplicationStateConflictError,
    ClientNotFoundError,
    ClientStateConflictError,
    DatabaseUnavailableError,
)
from auth.database.interface import AuthDatabase
from auth.database.mappers import (
    AdminMapper,
    ApplicationMapper,
    ClientMapper,
    OutboxOrderMapper,
)
from auth.database.models import AdminModel, ApplicationModel, ClientModel, OutboxOrderModel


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
                # Вставка идет до проверки `clients`: уникальный индекс на `applications`
                # сериализует конкурентную выдачу одобренной заявки с тем же именем.
                session.add(model)
                session.flush()
                taken_by_client = session.execute(
                    select(1)
                    .select_from(ClientModel)
                    .where(
                        ClientModel.name == name,
                        ClientModel.state != ClientState.REVOKED,
                    )
                    .limit(1)
                ).first()
                if taken_by_client is not None:
                    raise ApplicationNameTakenError(name)
                session.refresh(model)
        except IntegrityError as error:
            diag = getattr(error.orig, "diag", None)
            if getattr(diag, "constraint_name", None) != "uq_applications_active_name":
                raise
            raise ApplicationNameTakenError(name) from error
        return ApplicationMapper.to_dto(model)

    def get_application(self, application_id: UUID) -> ApplicationDTO:
        with self._transaction() as session:
            model = session.get(ApplicationModel, application_id)
        if model is None:
            raise ApplicationNotFoundError(application_id)
        return ApplicationMapper.to_dto(model)

    def list_applications(self, *, state: ApplicationState | None = None) -> list[ApplicationDTO]:
        stmt = select(ApplicationModel).order_by(
            ApplicationModel.created_at.desc(), ApplicationModel.id.asc()
        )
        if state is not None:
            stmt = stmt.where(ApplicationModel.state == state)
        with self._transaction() as session:
            models = session.scalars(stmt).all()
        return [ApplicationMapper.to_dto(model) for model in models]

    def _transition_pending(
        self,
        application_id: UUID,
        *,
        new_state: ApplicationState,
        rejection_reason: str | None = None,
    ) -> ApplicationDTO:
        stmt = (
            update(ApplicationModel)
            .where(
                ApplicationModel.id == application_id,
                ApplicationModel.state == ApplicationState.PENDING,
            )
            .values(
                state=new_state,
                rejection_reason=rejection_reason,
                updated_at=func.now(),
            )
            .returning(ApplicationModel)
        )
        with self._transaction() as session:
            model = session.scalars(stmt).one_or_none()
            if model is not None:
                return ApplicationMapper.to_dto(model)
            existing = session.get(ApplicationModel, application_id)
            if existing is None:
                raise ApplicationNotFoundError(application_id)
            raise ApplicationStateConflictError(application_id, ApplicationState(existing.state))

    def approve_application(self, application_id: UUID) -> ApplicationDTO:
        return self._transition_pending(application_id, new_state=ApplicationState.APPROVED)

    def reject_application(self, application_id: UUID, *, reason: str) -> ApplicationDTO:
        return self._transition_pending(
            application_id,
            new_state=ApplicationState.REJECTED,
            rejection_reason=reason,
        )

    def issue_application(
        self, *, application_id: UUID, client_id: UUID, secret_hash: str
    ) -> tuple[ApplicationDTO, ClientDTO | None]:
        stmt = (
            update(ApplicationModel)
            .where(
                ApplicationModel.id == application_id,
                ApplicationModel.state == ApplicationState.APPROVED,
            )
            .values(state=ApplicationState.ISSUED, updated_at=func.now())
            .returning(ApplicationModel)
        )
        with self._transaction() as session:
            app_model = session.scalars(stmt).one_or_none()
            if app_model is None:
                existing = session.get(ApplicationModel, application_id)
                if existing is None:
                    raise ApplicationNotFoundError(application_id)
                return ApplicationMapper.to_dto(existing), None

            client_model = ClientModel(
                id=client_id,
                name=app_model.name,
                description=app_model.description,
                state=ClientState.ACTIVE,
                secret_hash=secret_hash,
            )
            session.add(client_model)
            session.flush()
            session.refresh(client_model)
            return ApplicationMapper.to_dto(app_model), ClientMapper.to_dto(client_model)

    def list_clients(self, *, state: ClientState | None = None) -> list[ClientDTO]:
        stmt = select(ClientModel).order_by(ClientModel.created_at.desc(), ClientModel.id.asc())
        if state is not None:
            stmt = stmt.where(ClientModel.state == state)
        with self._transaction() as session:
            models = session.scalars(stmt).all()
        return [ClientMapper.to_dto(model) for model in models]

    def get_client(self, client_id: UUID) -> ClientDTO | None:
        with self._transaction() as session:
            model = session.get(ClientModel, client_id)
        return ClientMapper.to_dto(model) if model is not None else None

    def _update_client(
        self, session: Session, client_id: UUID, state_condition: object, **values: object
    ) -> ClientModel:
        stmt = (
            update(ClientModel)
            .where(ClientModel.id == client_id, state_condition)  # type: ignore[arg-type]
            .values(updated_at=func.now(), **values)
            .returning(ClientModel)
        )
        client = session.scalars(stmt).one_or_none()
        if client is not None:
            return client
        existing = session.get(ClientModel, client_id)
        if existing is None:
            raise ClientNotFoundError(client_id)
        raise ClientStateConflictError(client_id, ClientState(existing.state))

    @staticmethod
    def _record_orders(
        session: Session, client: ClientModel, items: list[tuple[UUID, OutboxTarget, OutboxAction]]
    ) -> list[OutboxOrderDTO]:
        orders = [
            OutboxOrderModel(
                id=order_id,
                target=target,
                action=action,
                client_id=client.id,
                client_name=client.name,
                state=OutboxState.PENDING,
                attempts=0,
                delivered_at=None,
            )
            for order_id, target, action in items
        ]
        session.add_all(orders)
        session.flush()
        for order in orders:
            session.refresh(order)
        return [OutboxOrderMapper.to_dto(order) for order in orders]

    def block_client(self, client_id: UUID, *, order_id: UUID) -> tuple[ClientDTO, OutboxOrderDTO]:
        with self._transaction() as session:
            client = self._update_client(
                session,
                client_id,
                ClientModel.state == ClientState.ACTIVE,
                state=ClientState.BLOCKED,
                token_version=ClientModel.token_version + 1,
            )
            items = [(order_id, OutboxTarget.NOTIFIER, OutboxAction.BLOCK)]
            return ClientMapper.to_dto(client), self._record_orders(session, client, items)[0]

    def unblock_client(self, client_id: UUID) -> ClientDTO:
        with self._transaction() as session:
            cond = ClientModel.state == ClientState.BLOCKED
            client = self._update_client(session, client_id, cond, state=ClientState.ACTIVE)
            return ClientMapper.to_dto(client)

    def revoke_client(
        self,
        client_id: UUID,
        *,
        reason: str | None,
        subscriptions_order_id: UUID,
        notifier_order_id: UUID,
        require_active: bool = False,
    ) -> tuple[ClientDTO, list[OutboxOrderDTO]]:
        cond = (
            ClientModel.state == ClientState.ACTIVE
            if require_active
            else ClientModel.state != ClientState.REVOKED
        )
        with self._transaction() as session:
            client = self._update_client(
                session,
                client_id,
                cond,
                state=ClientState.REVOKED,
                secret_hash=None,
                revocation_reason=reason,
                token_version=ClientModel.token_version + 1,
            )
            items = [
                (subscriptions_order_id, OutboxTarget.SUBSCRIPTIONS, OutboxAction.REVOKE),
                (notifier_order_id, OutboxTarget.NOTIFIER, OutboxAction.REVOKE),
            ]
            return ClientMapper.to_dto(client), self._record_orders(session, client, items)

    def reissue_client_secret(self, client_id: UUID, *, secret_hash: str) -> ClientDTO:
        with self._transaction() as session:
            client = self._update_client(
                session,
                client_id,
                ClientModel.state != ClientState.REVOKED,
                secret_hash=secret_hash,
                token_version=ClientModel.token_version + 1,
            )
            return ClientMapper.to_dto(client)

    def create_admin_if_absent(
        self, *, admin_id: UUID, username: str, password_hash: str
    ) -> tuple[AdminDTO, bool]:
        stmt = (
            pg_insert(AdminModel)
            .values(id=admin_id, username=username, password_hash=password_hash)
            .on_conflict_do_nothing(index_elements=[AdminModel.username])
            .returning(AdminModel)
        )
        with self._transaction() as session:
            created = session.scalars(stmt).one_or_none()
            if created is not None:
                return AdminMapper.to_dto(created), True
            existing = session.scalars(
                select(AdminModel).where(AdminModel.username == username)
            ).one()
            return AdminMapper.to_dto(existing), False

    def get_admin_by_username(self, username: str) -> AdminDTO | None:
        stmt = select(AdminModel).where(AdminModel.username == username)
        with self._transaction() as session:
            model = session.scalars(stmt).one_or_none()
        return AdminMapper.to_dto(model) if model is not None else None

    def count_applications_by_state(self) -> dict[ApplicationState, int]:
        stmt = select(ApplicationModel.state, func.count()).group_by(ApplicationModel.state)
        with self._transaction() as session:
            rows = session.execute(stmt).all()
        counts = {state: 0 for state in ApplicationState}
        for state_value, count in rows:
            counts[ApplicationState(state_value)] = count
        return counts
