"""WebSocket-эндпоинт доставки уведомлений сервисам-пользователям."""

import asyncio
import contextlib
import json
import logging
from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, WebSocket, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, ValidationError

from notifier.connections import ClientConnection, ConnectionHub
from notifier.database.errors import DatabaseUnavailableError
from notifier.delivery import NotificationDeliveryService

logger = logging.getLogger(__name__)
router = APIRouter()


class AckMessage(BaseModel):
    """Подтверждение получения уведомления (незнакомые поля игнорируются)."""

    model_config = ConfigDict(extra="ignore")
    notification_id: UUID


def _parse_headers(websocket: WebSocket) -> tuple[UUID, datetime] | None:
    """Читает `X-Client-Id` и `X-Client-Token-Expires-At`, проставленные gateway."""
    raw_id, raw_exp = (
        websocket.headers.get("x-client-id"),
        websocket.headers.get("x-client-token-expires-at"),
    )
    if not raw_id or not raw_exp:
        return None
    try:
        client_id, expires_at = UUID(raw_id), datetime.fromisoformat(raw_exp)
    except ValueError:
        return None
    return (client_id, expires_at.astimezone(UTC)) if expires_at.tzinfo is not None else None


async def _reject(
    ws: WebSocket, status_code: int, code: str, close_code: int, client_id: UUID | None = None
) -> None:
    """Отклоняет WebSocket-рукопожатие до `accept()` без утечки присланных заголовков."""
    extra = {"client_id": str(client_id)} if client_id is not None else None
    logger.warning("WebSocket rejected: %s", code, extra=extra)
    if "websocket.http.response" in ws.scope.get("extensions", {}):
        await ws.send_denial_response(JSONResponse({"code": code}, status_code=status_code))
    else:
        await ws.close(code=close_code, reason=code)


async def _close_on_expiry(connection: ClientConnection) -> None:
    if (delay := (connection.expires_at - datetime.now(UTC)).total_seconds()) > 0:
        await asyncio.sleep(delay)
    logger.info("closing WebSocket on token expiry", extra={"client_id": str(connection.client_id)})
    await connection.close(4001, "token_expired")


async def _handle_ack(
    text: str, conn: ClientConnection, delivery: NotificationDeliveryService, max_bytes: int
) -> bool:
    cid = str(conn.client_id)
    if len(text.encode("utf-8")) > max_bytes:
        logger.warning("WebSocket message exceeds size limit", extra={"client_id": cid})
        await conn.close(status.WS_1009_MESSAGE_TOO_BIG, "message_too_big")
        return False
    try:
        ack = AckMessage.model_validate(json.loads(text))
    except json.JSONDecodeError, ValidationError:
        logger.warning("malformed WebSocket acknowledgement ignored", extra={"client_id": cid})
        return True
    try:
        updated = await asyncio.to_thread(
            delivery.acknowledge, ack.notification_id, subscriber_id=conn.client_id
        )
    except DatabaseUnavailableError as error:
        extra = {"client_id": cid, "notification_id": str(ack.notification_id), "error": str(error)}
        logger.error("PostgreSQL unavailable on acknowledge", extra=extra)
        return True
    if updated is not None:
        ctx: dict[str, object] = {"client_id": cid, "notification_id": str(updated.id)}
        if (op_id := updated.payload.get("operation_id")) is not None:
            ctx["operation_id"] = str(op_id)
        logger.info("notification acknowledged", extra=ctx)
    return True


async def _receive_loop(
    ws: WebSocket, conn: ClientConnection, delivery: NotificationDeliveryService, max_bytes: int
) -> None:
    closed_task = asyncio.create_task(conn.closed_event.wait())
    try:
        while not conn.closed_event.is_set():
            recv_task = asyncio.create_task(ws.receive())
            done, _ = await asyncio.wait(
                {recv_task, closed_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if closed_task in done and recv_task not in done:
                recv_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await recv_task
                return
            try:
                message = recv_task.result()
            except Exception:
                return
            if message["type"] == "websocket.disconnect":
                return
            if (raw_bytes := message.get("bytes")) is not None:
                too_big = len(raw_bytes) > max_bytes
                await conn.close(
                    status.WS_1009_MESSAGE_TOO_BIG if too_big else status.WS_1003_UNSUPPORTED_DATA,
                    "message_too_big" if too_big else "unsupported_data",
                )
                return
            if (text := message.get("text")) is not None and not await _handle_ack(
                text, conn, delivery, max_bytes
            ):
                return
    finally:
        closed_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await closed_task


@router.websocket("/ws/notifications")
async def notifications_websocket(websocket: WebSocket) -> None:
    """Принимает WebSocket-соединение сервиса-пользователя для доставки уведомлений."""
    if (parsed := _parse_headers(websocket)) is None:
        return await _reject(websocket, 422, "invalid_headers", status.WS_1008_POLICY_VIOLATION)
    client_id, expires_at = parsed
    if expires_at <= datetime.now(UTC):
        return await _reject(websocket, 401, "token_expired", 4001, client_id)

    hub: ConnectionHub = websocket.app.state.hub
    delivery: NotificationDeliveryService = websocket.app.state.delivery
    max_bytes: int = websocket.app.state.settings.ws_max_message_bytes
    if not hub.is_accepting:
        return await _reject(websocket, 503, "signal_channel_unavailable", 1013, client_id)
    if not hub.try_reserve_slot(client_id):
        return await _reject(websocket, 429, "too_many_connections", 4008, client_id)

    try:
        await websocket.accept()
    except Exception:
        hub.release_reserved_slot(client_id)
        return

    cid = str(client_id)
    try:
        await asyncio.to_thread(delivery.reset_schedule, client_id)
    except DatabaseUnavailableError as error:
        hub.release_reserved_slot(client_id)
        extra = {"client_id": cid, "error": str(error)}
        logger.error("PostgreSQL unavailable on connect", extra=extra)
        with contextlib.suppress(Exception):
            await websocket.close(code=status.WS_1011_INTERNAL_ERROR, reason="database_unavailable")
        return

    if (conn := hub.register_reserved(client_id, websocket, expires_at)) is None:
        with contextlib.suppress(Exception):
            await websocket.close(code=1013, reason="signal_channel_unavailable")
        return

    logger.info("WebSocket connection accepted", extra={"client_id": cid})
    expiry_task = asyncio.create_task(_close_on_expiry(conn))
    try:
        hub.schedule_dispatch(client_id)
        await _receive_loop(websocket, conn, delivery, max_bytes)
    finally:
        expiry_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await expiry_task
        hub.unregister(conn)
        logger.info("WebSocket connection disconnected", extra={"client_id": cid})
