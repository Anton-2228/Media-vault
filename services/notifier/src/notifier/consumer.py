"""Фоновый консьюмер уведомлений из Kafka.

Вставляет уведомления в PostgreSQL с уникальным ограничением на id, подтверждает оффсет вручную
после вставки и рассылает сигнал в Redis pub/sub. Недоступность Redis оффсет не задерживает.
"""

import json
import logging
import threading
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

import confluent_kafka
from pydantic import ValidationError

from notifier.database.errors import DatabaseUnavailableError
from notifier.delivery import IncomingNotification, NotificationDeliveryService
from notifier.signals import SignalPublisher, SignalPublishError

logger = logging.getLogger(__name__)


def _log_context(
    subscriber_id: Any = None,
    notification_id: Any = None,
    payload: Any = None,
    notification_type: str | None = None,
) -> dict[str, object]:
    ctx: dict[str, object] = {}
    if subscriber_id is not None:
        ctx["client_id"] = str(subscriber_id)
    if notification_id is not None:
        ctx["notification_id"] = str(notification_id)
    if notification_type is not None:
        ctx["notification_type"] = notification_type
    if isinstance(payload, dict) and payload.get("operation_id") is not None:
        ctx["operation_id"] = str(payload["operation_id"])
    return ctx


@dataclass(frozen=True, slots=True)
class StoreOutcome:
    """Результат сохранения сообщения до подтверждения оффсета и отправки сигнала."""

    should_commit: bool
    signal_subscriber_id: UUID | None = None
    log_context: dict[str, object] = field(default_factory=dict)


class NotificationConsumer:
    """Фоновый консьюмер уведомлений из топика сервиса подписок."""

    def __init__(
        self,
        delivery: NotificationDeliveryService,
        signals: SignalPublisher,
        *,
        bootstrap_servers: str,
        group: str,
        notifications_topic: str,
        max_message_bytes: int,
        retry_pause: float = 5.0,
    ) -> None:
        self._delivery = delivery
        self._signals = signals
        self._topic = notifications_topic
        self._retry_pause = retry_pause
        self._config = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "message.max.bytes": max_message_bytes,
            "fetch.message.max.bytes": max_message_bytes,
            "logger": logging.getLogger("notifier.kafka"),
        }
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="kafka-consumer", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stopped.set()
        if self._thread.is_alive():
            self._thread.join()

    def store_message(self, value: bytes) -> StoreOutcome:
        """Разобрать и сохранить сообщение в БД. `should_commit=False` — БД недоступна."""
        try:
            raw = json.loads(value)
        except UnicodeDecodeError, json.JSONDecodeError:
            raw = None
        if not isinstance(raw, dict):
            logger.error("malformed notification message")
            return StoreOutcome(should_commit=True)

        try:
            note = IncomingNotification.model_validate(raw)
        except ValidationError:
            extra = _log_context(
                raw.get("subscriber_id"), raw.get("notification_id"), raw.get("payload")
            )
            logger.error("malformed notification message", extra=extra)
            return StoreOutcome(should_commit=True)

        ctx = _log_context(note.subscriber_id, note.notification_id, note.payload, note.type)
        try:
            stored = self._delivery.store_incoming(note)
        except DatabaseUnavailableError as error:
            logger.error(
                "PostgreSQL is unavailable, notification will be retried",
                extra=ctx | {"error": str(error)},
            )
            return StoreOutcome(should_commit=False, log_context=ctx)

        if stored is None:
            logger.info("duplicate notification ignored", extra=ctx)
            return StoreOutcome(should_commit=True, log_context=ctx)

        logger.info("notification stored", extra=ctx)
        return StoreOutcome(
            should_commit=True, signal_subscriber_id=note.subscriber_id, log_context=ctx
        )

    def publish_signal(self, subscriber_id: UUID, ctx: dict[str, object] | None = None) -> bool:
        """Отправить сигнал о готовности уведомлений; недоступность Redis не прерывает прием."""
        try:
            self._signals.publish_notifications_ready(subscriber_id)
        except SignalPublishError as error:
            extra = dict(ctx or {"client_id": str(subscriber_id)}) | {"error": str(error)}
            logger.warning("Redis is unavailable, signal deferred to periodic task", extra=extra)
            return False
        return True

    def handle(self, value: bytes) -> bool:
        """Сохранить сообщение и разослать сигнал (точка входа для модульных тестов)."""
        outcome = self.store_message(value)
        if not outcome.should_commit:
            return False
        if outcome.signal_subscriber_id is not None:
            self.publish_signal(outcome.signal_subscriber_id, outcome.log_context)
        return True

    def _loop(self) -> None:
        consumer = confluent_kafka.Consumer(self._config)
        consumer.subscribe([self._topic])
        try:
            while not self._stopped.is_set():
                message = consumer.poll(0.2)
                if message is None:
                    continue
                if message.error() is not None:
                    logger.warning("kafka consumer error", extra={"error": message.error().str()})
                    continue
                raw = message.value()
                try:
                    outcome = self.store_message(raw if raw is not None else b"")
                    if outcome.should_commit:
                        consumer.commit(message=message, asynchronous=False)
                        if outcome.signal_subscriber_id is not None:
                            self.publish_signal(outcome.signal_subscriber_id, outcome.log_context)
                    else:
                        tp = confluent_kafka.TopicPartition(
                            message.topic(), message.partition(), message.offset()
                        )
                        consumer.seek(tp)
                        self._stopped.wait(self._retry_pause)
                except confluent_kafka.KafkaException as error:
                    logger.warning("offset commit or seek failed", extra={"error": str(error)})
        finally:
            consumer.close()
