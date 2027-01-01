"""Публикация сигналов между экземплярами сервиса-нотифайера через Redis pub/sub."""

from abc import ABC, abstractmethod
from uuid import UUID

import redis

# Каналы Redis pub/sub: в сообщении передается только канонический UUID сервиса-пользователя.
NOTIFICATIONS_READY_CHANNEL = "notifier:notifications-ready"
CLOSE_CONNECTIONS_CHANNEL = "notifier:close-connections"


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
