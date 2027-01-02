"""Реестр WebSocket-соединений экземпляра и доставка уведомлений по сигналам Redis."""

import asyncio
import contextlib
import json
import logging
from datetime import UTC, datetime
from uuid import UUID

from fastapi import WebSocket

from notifier.database.dto import NotificationDTO
from notifier.database.errors import DatabaseUnavailableError
from notifier.database.interface import DEFAULT_CLAIM_LIMIT
from notifier.delivery import NotificationDeliveryService
from notifier.metrics import NOTIFICATION_RETRIES, OPEN_CONNECTIONS
from notifier.signals import SignalHandler

logger = logging.getLogger(__name__)


def serialize_outbound_notification(notification: NotificationDTO) -> str:
    """Сериализует уведомление в json-кадр контракта WebSocket."""
    received = notification.received_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return json.dumps(
        {
            "notification_id": str(notification.id),
            "type": notification.type,
            "received_at": received,
            "payload": notification.payload,
        },
        ensure_ascii=False,
    )


def _log_context(note: NotificationDTO) -> dict[str, object]:
    ctx: dict[str, object] = {
        "client_id": str(note.subscriber_id),
        "notification_id": str(note.id),
        "notification_type": note.type,
    }
    if (op_id := note.payload.get("operation_id")) is not None:
        ctx["operation_id"] = str(op_id)
    return ctx


class ClientConnection:
    """Открытое WebSocket-соединение сервиса-пользователя в памяти экземпляра."""

    def __init__(self, client_id: UUID, websocket: WebSocket, expires_at: datetime) -> None:
        self.client_id, self.expires_at = client_id, expires_at
        self.closed_event = asyncio.Event()
        self._websocket = websocket
        self._send_lock = asyncio.Lock()

    def mark_closed(self) -> None:
        self.closed_event.set()

    async def send_text(self, text: str) -> bool:
        async with self._send_lock:
            if self.closed_event.is_set():
                return False
            try:
                await self._websocket.send_text(text)
            except Exception:
                self.closed_event.set()
                return False
            return True

    async def close(self, code: int, reason: str) -> None:
        async with self._send_lock:
            if self.closed_event.is_set():
                return
            self.closed_event.set()
            with contextlib.suppress(Exception):
                await self._websocket.close(code=code, reason=reason)


class ConnectionHub(SignalHandler):
    """Управляет соединениями экземпляра и обрабатывает сигналы Redis pub/sub."""

    def __init__(
        self,
        delivery: NotificationDeliveryService,
        *,
        max_connections_per_client: int = 10,
        claim_batch_size: int = DEFAULT_CLAIM_LIMIT,
        accepting: bool = True,
    ) -> None:
        self._delivery = delivery
        self._max_connections = max_connections_per_client
        self._claim_batch_size = claim_batch_size
        self._accepting = accepting
        self._connections: dict[UUID, list[ClientConnection]] = {}
        self._pending_accepts: dict[UUID, int] = {}
        self._rr_index: dict[UUID, int] = {}
        self._dispatch_tasks: dict[UUID, asyncio.Task[None]] = {}
        self._rescan_needed: set[UUID] = set()

    @property
    def is_accepting(self) -> bool:
        return self._accepting

    @property
    def open_connections_count(self) -> int:
        return sum(len(items) for items in self._connections.values())

    def has_connections(self, client_id: UUID) -> bool:
        return bool(self._connections.get(client_id))

    def try_reserve_slot(self, client_id: UUID) -> bool:
        """Проверить лимит и зарезервировать слот до `await websocket.accept()`."""
        used = len(self._connections.get(client_id, ())) + self._pending_accepts.get(client_id, 0)
        if not self._accepting or used >= self._max_connections:
            return False
        self._pending_accepts[client_id] = self._pending_accepts.get(client_id, 0) + 1
        return True

    def release_reserved_slot(self, client_id: UUID) -> None:
        if (pending := self._pending_accepts.get(client_id, 0)) <= 1:
            self._pending_accepts.pop(client_id, None)
        else:
            self._pending_accepts[client_id] = pending - 1

    def register_reserved(
        self, client_id: UUID, websocket: WebSocket, expires_at: datetime
    ) -> ClientConnection | None:
        self.release_reserved_slot(client_id)
        if not self._accepting:
            return None
        conn = ClientConnection(client_id, websocket, expires_at)
        self._connections.setdefault(client_id, []).append(conn)
        OPEN_CONNECTIONS.set(self.open_connections_count)
        return conn

    def unregister(self, connection: ClientConnection) -> None:
        connection.mark_closed()
        if (items := self._connections.get(connection.client_id)) is None:
            return
        with contextlib.suppress(ValueError):
            items.remove(connection)
        if not items:
            self._connections.pop(connection.client_id, None)
            self._rr_index.pop(connection.client_id, None)
        OPEN_CONNECTIONS.set(self.open_connections_count)

    def schedule_dispatch(self, client_id: UUID) -> None:
        """Запланировать отправку; экземпляр без соединений клиента сигнал пропускает."""
        if not self.has_connections(client_id):
            return
        if (task := self._dispatch_tasks.get(client_id)) is not None and not task.done():
            self._rescan_needed.add(client_id)
            return
        self._dispatch_tasks[client_id] = asyncio.create_task(
            self._dispatch_loop(client_id), name=f"dispatch-{client_id}"
        )

    async def _dispatch_loop(self, client_id: UUID) -> None:
        try:
            while self.has_connections(client_id):
                self._rescan_needed.discard(client_id)
                try:
                    claimed = await asyncio.to_thread(
                        self._delivery.claim_due, client_id, limit=self._claim_batch_size
                    )
                except DatabaseUnavailableError as error:
                    extra = {"client_id": str(client_id), "error": str(error)}
                    logger.error("PostgreSQL unavailable on claim", extra=extra)
                    return
                for note in claimed:
                    if not await self._send_to_one(client_id, note):
                        logger.warning("claimed notification unsent", extra=_log_context(note))
                        return
                if len(claimed) < self._claim_batch_size and client_id not in self._rescan_needed:
                    return
        finally:
            self._dispatch_tasks.pop(client_id, None)
            self._rescan_needed.discard(client_id)

    async def _send_to_one(self, client_id: UUID, notification: NotificationDTO) -> bool:
        frame = serialize_outbound_notification(notification)
        while connections := self._connections.get(client_id):
            idx = self._rr_index.get(client_id, 0) % len(connections)
            self._rr_index[client_id] = idx + 1
            if await connections[idx].send_text(frame):
                if notification.attempts > 1:
                    NOTIFICATION_RETRIES.inc()
                logger.info("notification sent", extra=_log_context(notification))
                return True
            self.unregister(connections[idx])
        return False

    async def close_client_connections(
        self, client_id: UUID, *, code: int = 4003, reason: str = "client_closed"
    ) -> int:
        connections = self._connections.pop(client_id, [])
        self._rr_index.pop(client_id, None)
        OPEN_CONNECTIONS.set(self.open_connections_count)
        if connections:
            await asyncio.gather(*(conn.close(code, reason) for conn in connections))
            extra = {"client_id": str(client_id), "closed_count": len(connections)}
            logger.info("client connections closed", extra=extra)
        return len(connections)

    async def close_all_connections(self, *, code: int, reason: str) -> int:
        connections = [conn for items in self._connections.values() for conn in items]
        self._connections.clear()
        self._rr_index.clear()
        OPEN_CONNECTIONS.set(0)
        if connections:
            await asyncio.gather(*(conn.close(code, reason) for conn in connections))
        return len(connections)

    async def shutdown(self) -> None:
        self._accepting = False
        tasks = list(self._dispatch_tasks.values())
        self._dispatch_tasks.clear()
        self._rescan_needed.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self.close_all_connections(code=1001, reason="server_shutdown")

    async def on_notifications_ready(self, subscriber_id: UUID) -> None:
        self.schedule_dispatch(subscriber_id)

    async def on_close_connections(self, subscriber_id: UUID) -> None:
        await self.close_client_connections(subscriber_id)

    async def on_subscribed(self) -> None:
        self._accepting = True
        logger.info("Redis pub/sub subscribed, accepting WebSocket connections")

    async def on_unsubscribed(self) -> None:
        self._accepting = False
        closed = await self.close_all_connections(code=1013, reason="signal_channel_unavailable")
        logger.error("Redis pub/sub unsubscribed", extra={"closed_connections": closed})
