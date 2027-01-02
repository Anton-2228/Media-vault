"""Публикация и подписка на сигналы между экземплярами сервиса-нотифайера через Redis pub/sub."""

import asyncio
import contextlib
import logging
from abc import ABC, abstractmethod
from typing import Any
from uuid import UUID

import redis
import redis.asyncio as aioredis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

logger = logging.getLogger(__name__)

# Каналы Redis pub/sub: в сообщении передается только канонический UUID сервиса-пользователя.
NOTIFICATIONS_READY_CHANNEL = "notifier:notifications-ready"
CLOSE_CONNECTIONS_CHANNEL = "notifier:close-connections"
SIGNAL_CHANNELS = (NOTIFICATIONS_READY_CHANNEL, CLOSE_CONNECTIONS_CHANNEL)


class SignalPublishError(Exception):
    """Redis недоступен или отклонил публикацию сигнала."""


class SignalPublisher(ABC):
    """Интерфейс отправителя сигналов экземплярам сервиса-нотифайера."""

    @abstractmethod
    def publish_notifications_ready(self, subscriber_id: UUID) -> None:
        """Разослать сигнал «у сервиса-пользователя есть уведомления к отправке»."""

    @abstractmethod
    def publish_close_connections(self, subscriber_id: UUID) -> None:
        """Разослать сигнал «закрыть соединения сервиса-пользователя»."""

    @abstractmethod
    def close(self) -> None:
        """Освободить соединения с Redis."""


class RedisSignalPublisher(SignalPublisher):
    """Синхронный отправитель сигналов через Redis pub/sub."""

    def __init__(self, url: str, *, timeout: float = 2.0) -> None:
        self._client = redis.Redis.from_url(
            url, socket_connect_timeout=timeout, socket_timeout=timeout, decode_responses=True
        )

    def _publish(self, channel: str, subscriber_id: UUID) -> None:
        try:
            self._client.publish(channel, str(subscriber_id))
        except (redis.RedisError, OSError) as error:
            raise SignalPublishError(str(error)) from error

    def publish_notifications_ready(self, subscriber_id: UUID) -> None:
        self._publish(NOTIFICATIONS_READY_CHANNEL, subscriber_id)

    def publish_close_connections(self, subscriber_id: UUID) -> None:
        self._publish(CLOSE_CONNECTIONS_CHANNEL, subscriber_id)

    def close(self) -> None:
        self._client.close()


class SignalHandler(ABC):
    """Получатель событий подписки экземпляра на каналы сигналов Redis pub/sub."""

    @abstractmethod
    async def on_notifications_ready(self, subscriber_id: UUID) -> None: ...
    @abstractmethod
    async def on_close_connections(self, subscriber_id: UUID) -> None: ...
    @abstractmethod
    async def on_subscribed(self) -> None: ...
    @abstractmethod
    async def on_unsubscribed(self) -> None: ...


class SignalSubscriber(ABC):
    """Интерфейс фонового подписчика экземпляра на сигналы Redis pub/sub."""

    @abstractmethod
    def start(self, handler: SignalHandler) -> None: ...
    @abstractmethod
    async def stop(self) -> None: ...


class RedisSignalSubscriber(SignalSubscriber):
    """Асинхронный подписчик на Redis pub/sub без скрытых автоповторов.

    При любом обрыве подписки экземпляр закрывает все WebSocket-соединения и не принимает
    новых до явного переподключения и подтверждения подписки на оба канала.
    """

    def __init__(
        self,
        url: str,
        *,
        timeout: float = 2.0,
        health_check_interval: float = 5.0,
        reconnect_delay: float = 1.0,
    ) -> None:
        self._url, self._timeout = url, timeout
        self._health_check_interval = health_check_interval
        self._reconnect_delay = reconnect_delay
        self._stop_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None

    def start(self, handler: SignalHandler) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._run(handler), name="redis-signal-subscriber")

    async def stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _run(self, handler: SignalHandler) -> None:
        assert self._stop_event is not None
        subscribed = False
        while not self._stop_event.is_set():
            client: aioredis.Redis | None = None
            pubsub: aioredis.client.PubSub | None = None
            try:
                client = aioredis.Redis.from_url(
                    self._url,
                    socket_connect_timeout=self._timeout,
                    socket_timeout=self._timeout,
                    retry=Retry(NoBackoff(), 0),
                    decode_responses=True,
                )
                pubsub = client.pubsub()
                await pubsub.subscribe(*SIGNAL_CHANNELS)
                early = await self._await_subscriptions(pubsub)
                subscribed = True
                await handler.on_subscribed()
                for message in early:
                    await self._dispatch(message, handler)
                await self._listen(pubsub, handler)
            except asyncio.CancelledError:
                raise
            except (aioredis.RedisError, OSError, TimeoutError) as error:
                if subscribed:
                    subscribed = False
                    logger.error("Redis pub/sub subscription lost", extra={"error": str(error)})
                    await handler.on_unsubscribed()
                else:
                    logger.warning("Redis pub/sub unavailable", extra={"error": str(error)})
            finally:
                for resource in (pubsub, client):
                    if resource is not None:
                        with contextlib.suppress(Exception):
                            await resource.aclose()
            if not self._stop_event.is_set():
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self._reconnect_delay)

    async def _await_subscriptions(self, pubsub: aioredis.client.PubSub) -> list[dict[str, Any]]:
        confirmed: set[str] = set()
        early: list[dict[str, Any]] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._timeout
        while confirmed != set(SIGNAL_CHANNELS):
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError("timed out waiting for Redis subscribe confirmation")
            msg = await pubsub.get_message(ignore_subscribe_messages=False, timeout=remaining)
            if msg is None:
                continue
            if msg.get("type") == "subscribe":
                confirmed.add(str(msg.get("channel")))
            elif msg.get("type") == "message":
                early.append(msg)
        return early

    async def _listen(self, pubsub: aioredis.client.PubSub, handler: SignalHandler) -> None:
        assert self._stop_event is not None
        loop = asyncio.get_running_loop()
        last_activity, ping_sent_at = loop.time(), None
        poll_timeout = min(0.5, self._health_check_interval / 2, self._timeout / 2)
        while not self._stop_event.is_set():
            msg = await pubsub.get_message(ignore_subscribe_messages=False, timeout=poll_timeout)
            now = loop.time()
            if msg is not None:
                last_activity, msg_type = now, msg.get("type")
                if msg_type == "pong":
                    ping_sent_at = None
                elif msg_type == "message":
                    await self._dispatch(msg, handler)
                elif msg_type == "unsubscribe":
                    raise aioredis.ConnectionError("unsubscribed from Redis signal channel")
            elif ping_sent_at is not None and now - ping_sent_at >= self._timeout:
                raise aioredis.ConnectionError("Redis pub/sub health check timed out")
            elif ping_sent_at is None and now - last_activity >= self._health_check_interval:
                await pubsub.ping()
                ping_sent_at = now

    async def _dispatch(self, msg: dict[str, Any], handler: SignalHandler) -> None:
        channel = str(msg.get("channel", ""))
        try:
            subscriber_id = UUID(str(msg.get("data", "")))
        except ValueError:
            logger.warning("malformed Redis signal ignored", extra={"channel": channel})
            return
        if channel == NOTIFICATIONS_READY_CHANNEL:
            await handler.on_notifications_ready(subscriber_id)
        elif channel == CLOSE_CONNECTIONS_CHANNEL:
            await handler.on_close_connections(subscriber_id)
