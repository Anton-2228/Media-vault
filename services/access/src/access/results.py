"""Консьюмер результатов заданий сервиса обработки файлов.

Результат только ускоряет действие владельца: если он не дошел, то же действие выполнит
периодическая задача (раздел «ОПЕРАЦИИ» спецификации, «Сообщение в кафке не гарантирует
переход»). Оффсет подтверждается вручную после действия. Действие — короткие запросы к обертке и
кафке, поэтому пула воркеров и паузы партиции, как у сервиса обработки, здесь нет.
"""

import logging
import threading
from uuid import UUID

import confluent_kafka
from pydantic import BaseModel, ValidationError

from access.kafka import KafkaSendError
from access.owner import OwnerActions
from access.wrapper_client import OperationState, WrapperClient, WrapperUnavailableError

logger = logging.getLogger(__name__)

# Результаты, по которым действует владелец. Остальные (`rolling_back`, `completed`) подтверждаются
# без действий.
_OWNER_STATES = {
    OperationState.PROCESSED,
    OperationState.PROCESSING_FAILED,
    OperationState.STEPS_ROLLED_BACK,
}


class ResultMessage(BaseModel):
    """Результат по контракту сервиса обработки (его `README.md`, раздел «Результаты в кафке»)."""

    format_version: int
    operation_id: UUID
    state: str


class ResultConsumer:
    def __init__(
        self,
        wrapper: WrapperClient,
        owner: OwnerActions,
        *,
        bootstrap_servers: str,
        group: str,
        topic: str,
        max_message_bytes: int,
        retry_pause: float = 5,
    ) -> None:
        self._wrapper = wrapper
        self._owner = owner
        self._topic = topic
        self._retry_pause = retry_pause
        self._config = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group,
            # Оффсет подтверждается только после действия владельца.
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "message.max.bytes": max_message_bytes,
            "fetch.message.max.bytes": max_message_bytes,
            "logger": logging.getLogger("access.kafka"),
        }
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="kafka-consumer", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stopped.set()
        self._thread.join()

    def handle(self, value: bytes) -> bool:
        """Обработать результат. False — действие не доведено из-за недоступности обертки или
        кафки: оффсет не подтверждается, результат повторяется."""
        try:
            result = ResultMessage.model_validate_json(value)
        except ValidationError:
            # Повтор такого сообщения не обработается тоже.
            logger.error("malformed result message")
            return True
        context = {"operation_id": result.operation_id}
        try:
            operation = self._wrapper.get_operation(result.operation_id)
            context["client_id"] = operation.client_id
            if operation.state != result.state:
                logger.warning(
                    "stale result",
                    extra=context | {"state": operation.state, "result": result.state},
                )
            elif result.state in _OWNER_STATES:
                self._owner.act(operation)
            else:
                # shortcut: счет попыток отката и подтверждение очистки корзины добавит 2.4в.
                logger.info(
                    "result acknowledged without action", extra=context | {"result": result.state}
                )
        except (WrapperUnavailableError, KafkaSendError) as error:
            logger.error(
                "owner action not finished, result will be retried",
                extra=context | {"error": str(error)},
            )
            return False
        except Exception:
            # Повтор не поможет: операцию, оставшуюся в своем состоянии, подхватит периодическая
            # задача.
            logger.exception("result handling failed", extra=context)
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
                try:
                    if self.handle(message.value()):
                        consumer.commit(message=message, asynchronous=False)
                    else:
                        # Назад к тому же сообщению: подтверждение следующего сообщения партиции
                        # подтвердило бы и это.
                        consumer.seek(
                            confluent_kafka.TopicPartition(
                                message.topic(), message.partition(), message.offset()
                            )
                        )
                        self._stopped.wait(self._retry_pause)
                except confluent_kafka.KafkaException as error:
                    # Партицию отозвали посреди действия: результат получит ее новый владелец.
                    logger.warning("offset commit or seek failed", extra={"error": str(error)})
        finally:
            consumer.close()
