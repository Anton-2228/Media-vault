"""Отправка сообщений в кафку.

Общие требования к сообщениям (раздел «Контракты между сервисами» дорожной карты): ключ — id
операции, в теле поле с версией формата, продьюсер с включенной идемпотентностью, предел
размера сообщения тот же, что у брокера и консьюмеров.
"""

import json
import logging
import threading
from abc import ABC, abstractmethod
from concurrent.futures import Future
from typing import Any
from uuid import UUID

import confluent_kafka

# Сколько ждать подтверждения брокера, включая повторы отправки. Обертка ждет ответа на
# сообщение о результате передачи 5 секунд, отправка задания укладывается в них.
_DELIVERY_TIMEOUT_MS = 4000


class KafkaSendError(Exception):
    """Сообщение не принято брокером: кафка недоступна или отклонила его. Отправка не удалась,
    и сообщение не будет доставлено позже."""


class Producer(ABC):
    @abstractmethod
    def send(self, topic: str, key: UUID, message: dict[str, Any]) -> None:
        """Отправить сообщение и дождаться подтверждения брокера. Иначе `KafkaSendError`."""

    @abstractmethod
    def close(self) -> None:
        """Освободить соединения. Вызывается при остановке сервиса."""


class KafkaProducer(Producer):
    def __init__(self, bootstrap_servers: str, max_message_bytes: int) -> None:
        self._producer = confluent_kafka.Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                # Повтор отправки после сбоя сети не порождает второе сообщение.
                "enable.idempotence": True,
                "message.max.bytes": max_message_bytes,
                "delivery.timeout.ms": _DELIVERY_TIMEOUT_MS,
                # Логи librdkafka идут через json-форматтер, а не в stderr.
                "logger": logging.getLogger("access.kafka"),
            }
        )
        # Подтверждения и логи librdkafka приходят только через poll(). Отдельный поток
        # вызывает его все время: иначе без отправок логи копились бы в памяти.
        self._closed = threading.Event()
        self._poller = threading.Thread(target=self._poll, name="kafka-poll", daemon=True)
        self._poller.start()

    def _poll(self) -> None:
        while not self._closed.is_set():
            self._producer.poll(0.5)

    def send(self, topic: str, key: UUID, message: dict[str, Any]) -> None:
        delivered: Future[confluent_kafka.KafkaError | None] = Future()
        try:
            self._producer.produce(
                topic,
                key=str(key).encode(),
                value=json.dumps(message, ensure_ascii=False).encode(),
                on_delivery=lambda error, _: delivered.set_result(error),
            )
        except (confluent_kafka.KafkaException, BufferError) as error:
            raise KafkaSendError(str(error)) from error
        try:
            # Подтверждение или ошибка приходят не позже delivery.timeout.ms, запас на poll().
            error = delivered.result(timeout=_DELIVERY_TIMEOUT_MS / 1000 + 5)
        except TimeoutError as timeout:
            raise KafkaSendError("no delivery report from librdkafka") from timeout
        if error is not None:
            raise KafkaSendError(error.str())

    def close(self) -> None:
        self._closed.set()
        self._poller.join()
        self._producer.flush(_DELIVERY_TIMEOUT_MS / 1000)
