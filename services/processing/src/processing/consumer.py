"""Консьюмер заданий: поток, который только опрашивает брокер, и пул воркеров.

Правила — раздел «ОПЕРАЦИИ» спецификации, «Работа с кафкой в сервисе обработки файлов»: задание
выполняется в пуле, следующие задания его партиции ждут в памяти, оффсет подтверждается вручную
после задания, при отзыве партиции ее задания прерываются. Консьюмер librdkafka трогает только
поток консьюмера: воркеры передают ему исходы через очередь.
"""

import json
import logging
import queue
import threading
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from uuid import UUID

import confluent_kafka
from pydantic import BaseModel, ValidationError

from processing.jobs import JobRunner, Outcome
from processing.metrics import CONSUMER_LAG

logger = logging.getLogger(__name__)

# Сколько заданий партиции ждут в памяти. При стольких партиция встает на паузу, а снимается с
# нее, когда осталась половина: после снятия следующее сообщение приходит через 0,4-0,9 с, и
# воркеру должно хватить работы на это время.
MAX_WAITING = 100


class JobMessage(BaseModel):
    """Задание по контракту сервиса доступа (его `README.md`, раздел «Задания в кафке»)."""

    format_version: int
    operation_id: UUID
    state: str


@dataclass
class _Partition:
    """Задания одной назначенной партиции: в работе не больше одного."""

    cancelled: threading.Event = field(default_factory=threading.Event)
    # Сообщения, полученные, пока задание партиции в работе. Выполняются по порядку после
    # подтверждения текущего.
    waiting: deque[confluent_kafka.Message] = field(default_factory=deque)
    busy: bool = False
    paused: bool = False


class JobConsumer:
    def __init__(
        self,
        runner: JobRunner,
        *,
        bootstrap_servers: str,
        group: str,
        topic: str,
        max_message_bytes: int,
        workers: int,
    ) -> None:
        self._runner = runner
        self._topic = topic
        self._config = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group,
            # Оффсет подтверждается только после задания.
            "enable.auto.commit": False,
            # Задания, отправленные до первого запуска группы, тоже выполняются.
            "auto.offset.reset": "earliest",
            "message.max.bytes": max_message_bytes,
            "fetch.message.max.bytes": max_message_bytes,
            "statistics.interval.ms": 15000,
            "stats_cb": self._update_lag,
            "logger": logging.getLogger("processing.kafka"),
        }
        self._pool = ThreadPoolExecutor(workers, thread_name_prefix="job")
        self._finished: queue.SimpleQueue[tuple[_Partition, confluent_kafka.Message]] = (
            queue.SimpleQueue()
        )
        self._partitions: dict[int, _Partition] = {}
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="kafka-consumer", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        """Отдать партиции и дождаться воркеров: прерванные задания останавливаются у границы
        шага, и их продолжит новый владелец партиции."""
        self._stopped.set()
        self._thread.join()
        self._pool.shutdown(wait=True, cancel_futures=True)

    def _loop(self) -> None:
        consumer = confluent_kafka.Consumer(self._config)
        consumer.subscribe(
            [self._topic], on_assign=self._assigned, on_revoke=self._revoked, on_lost=self._revoked
        )
        try:
            while not self._stopped.is_set():
                self._commit_finished(consumer)
                # Столько же ждет завершенное задание, прежде чем начнется следующее.
                message = consumer.poll(0.02)
                if message is None:
                    continue
                if message.error() is not None:
                    logger.warning("kafka consumer error", extra={"error": message.error().str()})
                    continue
                self._accept(consumer, message)
        finally:
            # Завершенные задания подтверждаются, а закрытие отзывает партиции: идущие задания
            # прерываются.
            self._commit_finished(consumer)
            consumer.close()

    def _assigned(
        self, consumer: confluent_kafka.Consumer, partitions: list[confluent_kafka.TopicPartition]
    ) -> None:
        for partition in partitions:
            self._partitions[partition.partition] = _Partition()
        consumer.assign(partitions)
        # librdkafka сохраняет паузу после отзыва и повторного назначения: без снятия партиция,
        # отозванная посреди задания, больше не читалась бы.
        consumer.resume(partitions)
        logger.info("partitions assigned", extra={"partitions": [p.partition for p in partitions]})

    def _revoked(
        self, consumer: confluent_kafka.Consumer, partitions: list[confluent_kafka.TopicPartition]
    ) -> None:
        for partition in partitions:
            state = self._partitions.pop(partition.partition, None)
            if state is not None:
                state.cancelled.set()
        logger.info("partitions revoked", extra={"partitions": [p.partition for p in partitions]})

    def _accept(self, consumer: confluent_kafka.Consumer, message: confluent_kafka.Message) -> None:
        partition = self._partitions.get(message.partition())
        if partition is None:
            return
        partition.waiting.append(message)
        if not partition.busy:
            self._start_next(partition)
        if len(partition.waiting) >= MAX_WAITING and not partition.paused:
            consumer.pause([confluent_kafka.TopicPartition(message.topic(), message.partition())])
            partition.paused = True

    def _start_next(self, partition: _Partition) -> None:
        message = partition.waiting.popleft()
        partition.busy = True
        future = self._pool.submit(self._execute, message, partition.cancelled)

        def finished(_: Future[Outcome | None]) -> None:
            self._finished.put((partition, message))

        future.add_done_callback(finished)

    def _execute(
        self, message: confluent_kafka.Message, cancelled: threading.Event
    ) -> Outcome | None:
        try:
            job = JobMessage.model_validate_json(message.value())
        except ValidationError:
            # Повтор такого сообщения не выполнится тоже: оффсет подтверждается.
            logger.error(
                "malformed job message",
                extra={"partition": message.partition(), "offset": message.offset()},
            )
            return None
        return self._runner.run(job.operation_id, job.state, cancelled)

    def _commit_finished(self, consumer: confluent_kafka.Consumer) -> None:
        while True:
            try:
                partition, message = self._finished.get_nowait()
            except queue.Empty:
                return
            if partition.cancelled.is_set():
                # Партиция отозвана: оффсет не подтверждается, задание продолжит новый владелец.
                continue
            committed = confluent_kafka.TopicPartition(
                message.topic(), message.partition(), message.offset() + 1
            )
            try:
                consumer.commit(offsets=[committed], asynchronous=False)
            except confluent_kafka.KafkaException as error:
                # Задание придет повторно и будет отброшено как устаревшее или продолжено.
                logger.warning("offset commit failed", extra={"error": str(error)})
            if partition.waiting and not self._stopped.is_set():
                self._start_next(partition)
            else:
                partition.busy = False
            if partition.paused and len(partition.waiting) <= MAX_WAITING // 2:
                consumer.resume(
                    [confluent_kafka.TopicPartition(message.topic(), message.partition())]
                )
                partition.paused = False

    def _update_lag(self, report: str) -> None:
        """Статистика librdkafka: отставание по партициям — до последнего подтвержденного."""
        partitions = json.loads(report).get("topics", {}).get(self._topic, {}).get("partitions", {})
        CONSUMER_LAG.clear()
        for number, stats in partitions.items():
            if number != "-1" and stats.get("consumer_lag", -1) >= 0:
                CONSUMER_LAG.labels(self._topic, number).set(stats["consumer_lag"])
