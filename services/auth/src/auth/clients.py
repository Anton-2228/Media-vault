import logging
import uuid
from uuid import UUID

from auth.database.dto import ClientDTO, ClientState
from auth.database.interface import AuthDatabase
from auth.outbox import OutboxDispatcher
from auth.security import SecretHasher

logger = logging.getLogger(__name__)


class ClientsService:
    """Бизнес-логика зарегистрированных сервисов-пользователей."""

    def __init__(
        self,
        database: AuthDatabase,
        hasher: SecretHasher,
        *,
        outbox_dispatcher: OutboxDispatcher | None = None,
    ) -> None:
        self._database = database
        self._hasher = hasher
        self._outbox_dispatcher = outbox_dispatcher

    def list_clients(self, *, state: ClientState | None = None) -> list[ClientDTO]:
        """Вернуть список сервисов-пользователей с необязательным фильтром по состоянию."""
        return self._database.list_clients(state=state)

    def block(self, client_id: UUID) -> ClientDTO:
        """Заблокировать активный сервис-пользователь и записать поручение нотифайеру."""
        client, order = self._database.block_client(client_id, order_id=uuid.uuid4())
        extra = {"client_id": client.id, "actor": "admin", "action": "block"}
        logger.info("client blocked", extra=extra)
        if self._outbox_dispatcher is not None:
            self._outbox_dispatcher.dispatch([order])
        return client

    def unblock(self, client_id: UUID) -> ClientDTO:
        """Снять блокировку с заблокированного сервиса-пользователя."""
        client = self._database.unblock_client(client_id)
        extra = {"client_id": client.id, "actor": "admin", "action": "unblock"}
        logger.info("client unblocked", extra=extra)
        return client

    def revoke_by_admin(self, client_id: UUID, *, reason: str) -> ClientDTO:
        """Отозвать регистрацию сервиса-пользователя администратором с указанием причины."""
        client, orders = self._database.revoke_client(
            client_id,
            reason=reason,
            subscriptions_order_id=uuid.uuid4(),
            notifier_order_id=uuid.uuid4(),
        )
        extra = {"client_id": client.id, "actor": "admin", "action": "revoke", "reason": reason}
        logger.info("client revoked", extra=extra)
        if self._outbox_dispatcher is not None:
            self._outbox_dispatcher.dispatch(orders)
        return client

    def revoke_by_self(self, client_id: UUID) -> ClientDTO:
        """Отозвать регистрацию самим активным сервисом-пользователем."""
        client, orders = self._database.revoke_client(
            client_id,
            reason=None,
            subscriptions_order_id=uuid.uuid4(),
            notifier_order_id=uuid.uuid4(),
            require_active=True,
        )
        extra = {"client_id": client.id, "actor": "client", "action": "revoke"}
        logger.info("client revoked", extra=extra)
        if self._outbox_dispatcher is not None:
            self._outbox_dispatcher.dispatch(orders)
        return client

    def reissue_secret(self, client_id: UUID) -> tuple[ClientDTO, str]:
        """Перевыпустить секрет неотозванного сервиса-пользователя и вернуть его один раз."""
        secret = self._hasher.generate_secret()
        client = self._database.reissue_client_secret(
            client_id, secret_hash=self._hasher.hash(secret)
        )
        extra = {"client_id": client.id, "actor": "admin", "action": "reissue_secret"}
        logger.info("client secret reissued", extra=extra)
        return client, secret
