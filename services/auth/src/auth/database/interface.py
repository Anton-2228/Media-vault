from abc import ABC, abstractmethod
from datetime import datetime
from uuid import UUID

from auth.database.dto import (
    AdminDTO,
    ApplicationDTO,
    ApplicationState,
    ClientDTO,
    ClientState,
    OutboxMetricsDTO,
    OutboxOrderDTO,
    OutboxTarget,
)


class AuthDatabase(ABC):
    """Интерфейс модуля базы данных сервиса авторизации."""

    @abstractmethod
    def close(self) -> None:
        """Закрыть пул соединений с базой данных."""

    @abstractmethod
    def create_application(
        self, *, application_id: UUID, name: str, description: str
    ) -> ApplicationDTO:
        """Создать заявку в состоянии «ожидает».

        Бросает `ApplicationNameTakenError`, если название занято ожидающей/одобренной
        заявкой или действующим сервисом-пользователем.
        """

    @abstractmethod
    def get_application(self, application_id: UUID) -> ApplicationDTO:
        """Прочитать заявку по id. Бросает `ApplicationNotFoundError`, если ее нет."""

    @abstractmethod
    def list_applications(self, *, state: ApplicationState | None = None) -> list[ApplicationDTO]:
        """Вернуть список заявок с необязательной фильтрацией по состоянию."""

    @abstractmethod
    def approve_application(self, application_id: UUID) -> ApplicationDTO:
        """Одобрить ожидающую заявку одним условным обновлением.

        Бросает `ApplicationNotFoundError`, если заявки нет, и
        `ApplicationStateConflictError`, если заявка не в состоянии «ожидает».
        """

    @abstractmethod
    def reject_application(self, application_id: UUID, *, reason: str) -> ApplicationDTO:
        """Отклонить ожидающую заявку с причиной одним условным обновлением.

        Бросает `ApplicationNotFoundError`, если заявки нет, и
        `ApplicationStateConflictError`, если заявка не в состоянии «ожидает».
        """

    @abstractmethod
    def issue_application(
        self, *, application_id: UUID, client_id: UUID, secret_hash: str
    ) -> tuple[ApplicationDTO, ClientDTO | None]:
        """Атомарно перевести одобренную заявку в «выдана» и создать сервис-пользователь.

        Если заявка уже не в состоянии «одобрена», возвращает ее текущее состояние
        и `None` вместо клиента. Бросает `ApplicationNotFoundError`, если заявки нет.
        """

    @abstractmethod
    def list_clients(self, *, state: ClientState | None = None) -> list[ClientDTO]:
        """Вернуть список сервисов-пользователей с необязательной фильтрацией по состоянию."""

    @abstractmethod
    def get_client(self, client_id: UUID) -> ClientDTO | None:
        """Прочитать сервис-пользователь по id или вернуть None, если его нет."""

    @abstractmethod
    def block_client(self, client_id: UUID, *, order_id: UUID) -> tuple[ClientDTO, OutboxOrderDTO]:
        """Атомарно заблокировать активный сервис-пользователь и создать поручение нотифайеру."""

    @abstractmethod
    def unblock_client(self, client_id: UUID) -> ClientDTO:
        """Разблокировать заблокированный сервис-пользователь одним условным обновлением."""

    @abstractmethod
    def revoke_client(
        self,
        client_id: UUID,
        *,
        reason: str | None,
        subscriptions_order_id: UUID,
        notifier_order_id: UUID,
        require_active: bool = False,
    ) -> tuple[ClientDTO, list[OutboxOrderDTO]]:
        """Атомарно отозвать регистрацию сервиса-пользователя и создать два поручения."""

    @abstractmethod
    def reissue_client_secret(self, client_id: UUID, *, secret_hash: str) -> ClientDTO:
        """Заменить хеш секрета и увеличить версию токена для неотозванного клиента."""

    @abstractmethod
    def create_admin_if_absent(
        self, *, admin_id: UUID, username: str, password_hash: str
    ) -> tuple[AdminDTO, bool]:
        """Идемпотентно создать администратора, если учетной записи с таким именем еще нет.

        Возвращает `(admin, created)`: `created=False`, если администратор уже существовал.
        """

    @abstractmethod
    def get_admin_by_username(self, username: str) -> AdminDTO | None:
        """Найти администратора по имени пользователя или вернуть None."""

    @abstractmethod
    def count_applications_by_state(self) -> dict[ApplicationState, int]:
        """Вернуть количество заявок в каждом состоянии."""

    @abstractmethod
    def delete_old_applications(self, *, older_than_seconds: float) -> int:
        """Удалить отклоненные и выданные заявки, обновленные раньше заданного срока."""

    @abstractmethod
    def list_due_outbox_orders(self, *, limit: int) -> list[OutboxOrderDTO]:
        """Выбрать порцию ожидающих поручений с наступившим временем следующей попытки."""

    @abstractmethod
    def mark_outbox_order_delivered(self, order_id: UUID) -> OutboxOrderDTO | None:
        """Пометить ожидающее поручение доставленным одним условным обновлением."""

    @abstractmethod
    def record_outbox_attempt_failed(
        self, order_id: UUID, *, retry_delay: float, retry_max_delay: float
    ) -> OutboxOrderDTO | None:
        """Увеличить счетчик попыток и сдвинуть время следующей попытки по экспоненте."""

    @abstractmethod
    def requeue_outbox_orders_since(
        self, since: datetime, *, target: OutboxTarget | None = None
    ) -> list[OutboxOrderDTO]:
        """Перевести поручения, созданные начиная с `since`, в ожидание для переотправки."""

    @abstractmethod
    def get_outbox_metrics(self) -> OutboxMetricsDTO:
        """Вернуть число поручений по состояниям и возраст самого старого недоставленного."""
