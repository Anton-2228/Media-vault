"""Консьюмер событий об изменениях в файловом хранилище.

Читает события из топика сервиса доступа, подбирает сработавшие подписки и публикует по одному
уведомлению в топик сервиса-нотифайера. Оффсет подтверждается вручную после записи всех уведомлений.
"""

import json
import logging
import threading
from typing import Any

import confluent_kafka
from pydantic import ValidationError

from subscriptions.database.dto import ChangeType
from subscriptions.database.errors import DatabaseUnavailableError
from subscriptions.kafka import KafkaSendError, Producer
from subscriptions.matching import ChangeEvent, EventMatcher

logger = logging.getLogger(__name__)
_KNOWN_CHANGE_TYPES = frozenset(item.value for item in ChangeType)


def _raw_context(raw: dict[str, Any]) -> dict[str, object]:
    return {k: raw[k] for k in ("operation_id", "client_id") if raw.get(k) is not None}


class EventConsumer:
    """Фоновый консьюмер событий об изменениях в файловом хранилище."""

    def __init__(
        self,
        matcher: EventMatcher,
        producer: Producer,
        *,
        bootstrap_servers: str,
        group: str,
        events_topic: str,
        notifications_topic: str,
        max_message_bytes: int,
        retry_pause: float = 5.0,
    ) -> None:
        self._matcher = matcher
        self._producer = producer
        self._events_topic = events_topic
        self._notifications_topic = notifications_topic
        self._retry_pause = retry_pause
        self._config = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group,
            # Оффсет подтверждается вручную только после записи всех уведомлений в топик.
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "message.max.bytes": max_message_bytes,
            "fetch.message.max.bytes": max_message_bytes,
            "logger": logging.getLogger("subscriptions.kafka"),
        }
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="kafka-consumer", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stopped.set()
        self._thread.join()

    def handle(self, value: bytes) -> bool:
        """Обработать событие. False — БД или кафка недоступны, оффсет не подтверждается."""
        try:
            raw = json.loads(value)
        except UnicodeDecodeError, json.JSONDecodeError:
            raw = None
        if not isinstance(raw, dict):
            logger.error("malformed event message")
            return True

        # События незнакомого типа подтверждаются без уведомлений (аддитивная эволюция контракта).
        raw_type = raw.get("change_type")
        if isinstance(raw_type, str) and raw_type not in _KNOWN_CHANGE_TYPES:
            extra = _raw_context(raw) | {"change_type": raw_type}
            logger.info("ignoring unknown event type", extra=extra)
            return True

        try:
            event = ChangeEvent.model_validate(raw)
        except ValidationError:
            logger.error("malformed event message", extra=_raw_context(raw))
            return True

        ctx: dict[str, object] = {"operation_id": event.operation_id, "client_id": event.client_id}
        try:
            notifications = self._matcher.match(event)
        except DatabaseUnavailableError as error:
            extra = ctx | {"error": str(error)}
            logger.error("PostgreSQL is unavailable, event will be retried", extra=extra)
            return False

        for note in notifications:
            try:
                self._producer.send(
                    self._notifications_topic, note.subscriber_id, note.to_kafka_message()
                )
            except KafkaSendError as error:
                extra = ctx | {
                    "notification_id": note.notification_id,
                    "subscriber_id": note.subscriber_id,
                    "error": str(error),
                }
                logger.error("failed to publish notification, event will be retried", extra=extra)
                return False

        extra = ctx | {
            "file_id": event.file_id,
            "change_type": event.change_type.value,
            "notifications_sent": len(notifications),
        }
        logger.info("event processed", extra=extra)
        return True

    def _loop(self) -> None:
        consumer = confluent_kafka.Consumer(self._config)
        consumer.subscribe([self._events_topic])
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
                    if self.handle(raw if raw is not None else b""):
                        consumer.commit(message=message, asynchronous=False)
                    else:
                        # Назад к тому же сообщению: подтверждение следующего подтвердило бы и это.
                        tp = confluent_kafka.TopicPartition(
                            message.topic(), message.partition(), message.offset()
                        )
                        consumer.seek(tp)
                        self._stopped.wait(self._retry_pause)
                except confluent_kafka.KafkaException as error:
                    # Партицию отозвали посреди обработки: событие получит ее новый владелец.
                    logger.warning("offset commit or seek failed", extra={"error": str(error)})
        finally:
            consumer.close()
