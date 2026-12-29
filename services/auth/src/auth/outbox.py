"""Доставка исходящих поручений сервису подписок и сервису-нотифайеру."""

import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime

import httpx2 as httpx

from auth.database.dto import OutboxOrderDTO, OutboxTarget
from auth.database.interface import AuthDatabase
from auth.metrics import OUTBOX_OVERDUE_TOTAL
from auth.settings import WorkerSettings

logger = logging.getLogger(__name__)
OUTBOX_ORDER_PATH = "/internal/auth-orders"


class OutboxDeliveryError(Exception):
    """Получатель недоступен или не подтвердил обработку поручения."""


@dataclass(frozen=True, slots=True)
class ResendResult:
    """Итог переотправки исходящих поручений за период."""

    requeued: int
    delivered: int
    failed: int


class OutboxSender(ABC):
    """Отправка одного исходящего поручения целевому сервису."""

    @abstractmethod
    def send(self, order: OutboxOrderDTO) -> None:
        """Отправить поручение; при ошибке или статусе не 2xx бросить `OutboxDeliveryError`."""

    @abstractmethod
    def close(self) -> None:
        """Освободить сетевые ресурсы отправителя."""


class HttpOutboxSender(OutboxSender):
    """HTTP-отправитель исходящих поручений в `subscriptions` и `notifier`."""

    def __init__(
        self,
        *,
        subscriptions_url: str,
        notifier_url: str,
        timeout: float = 10.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._urls = {
            OutboxTarget.SUBSCRIPTIONS: subscriptions_url.rstrip("/"),
            OutboxTarget.NOTIFIER: notifier_url.rstrip("/"),
        }
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(timeout=timeout)

    def send(self, order: OutboxOrderDTO) -> None:
        url = f"{self._urls[order.target]}{OUTBOX_ORDER_PATH}"
        payload = {
            "order_id": str(order.id),
            "action": order.action.value,
            "client_id": str(order.client_id),
            "client_name": order.client_name,
        }
        try:
            response = self._client.post(url, json=payload)
        except httpx.HTTPError as error:
            raise OutboxDeliveryError(str(error)) from error
        if not (200 <= response.status_code < 300):
            raise OutboxDeliveryError(f"receiver returned HTTP {response.status_code}")

    def close(self) -> None:
        if self._owns_client:
            self._client.close()


class OutboxDelivery:
    """Доставка поручений, экспоненциальные повторы и переотправка с момента T."""

    def __init__(
        self,
        database: AuthDatabase,
        sender: OutboxSender,
        *,
        retry_delay: float = 30.0,
        retry_max_delay: float = 600.0,
        overdue_threshold: float = 3600.0,
        batch_size: int = 50,
    ) -> None:
        self._database = database
        self._sender = sender
        self._retry_delay = retry_delay
        self._retry_max_delay = retry_max_delay
        self._overdue_threshold = overdue_threshold
        self._batch_size = batch_size

    @classmethod
    def from_settings(
        cls, database: AuthDatabase, settings: WorkerSettings, *, sender: OutboxSender | None = None
    ) -> OutboxDelivery:
        resolved_sender = sender or HttpOutboxSender(
            subscriptions_url=settings.subscriptions_url,
            notifier_url=settings.notifier_url,
            timeout=settings.outbox_request_timeout,
        )
        return cls(
            database,
            resolved_sender,
            retry_delay=settings.outbox_retry_delay,
            retry_max_delay=settings.outbox_retry_max_delay,
            overdue_threshold=settings.outbox_overdue_threshold,
            batch_size=settings.outbox_batch_size,
        )

    def deliver_order(self, order: OutboxOrderDTO) -> bool:
        """Выполнить одну попытку доставки поручения и зафиксировать итог в БД."""
        ctx = {
            "client_id": order.client_id,
            "order_id": order.id,
            "target": order.target.value,
            "action": order.action.value,
        }
        try:
            self._sender.send(order)
        except OutboxDeliveryError as error:
            updated = self._database.record_outbox_attempt_failed(
                order.id, retry_delay=self._retry_delay, retry_max_delay=self._retry_max_delay
            )
            if updated is None:
                return True  # другой экземпляр уже подтвердил доставку
            age = max(0.0, (updated.updated_at - updated.created_at).total_seconds())
            extra = ctx | {
                "attempts": updated.attempts,
                "next_attempt_at": updated.next_attempt_at.isoformat(),
                "error": str(error),
            }
            if age >= self._overdue_threshold:
                OUTBOX_OVERDUE_TOTAL.labels(order.target.value, order.action.value).inc()
                logger.error(
                    "outbox order delivery overdue", extra=extra | {"age_seconds": round(age, 1)}
                )
            else:
                logger.warning("outbox order delivery failed", extra=extra)
            return False

        self._database.mark_outbox_order_delivered(order.id)
        logger.info("outbox order delivered", extra=ctx)
        return True

    def _deliver_each(self, orders: Iterable[OutboxOrderDTO]) -> tuple[int, int]:
        delivered = failed = 0
        for order in orders:
            try:
                if self.deliver_order(order):
                    delivered += 1
                else:
                    failed += 1
            except Exception:
                failed += 1
                logger.exception(
                    "unexpected error delivering outbox order",
                    extra={"client_id": order.client_id, "order_id": order.id},
                )
        return delivered, failed

    def deliver_due_batch(self) -> int:
        """Доставить порцию ожидающих поручений с наступившим временем попытки."""
        delivered, _ = self._deliver_each(
            self._database.list_due_outbox_orders(limit=self._batch_size)
        )
        return delivered

    def resend_since(self, since: datetime, *, target: OutboxTarget | None = None) -> ResendResult:
        """Перевести в ожидание и сразу переотправить поручения, созданные с момента `since`."""
        orders = self._database.requeue_outbox_orders_since(since, target=target)
        delivered, failed = self._deliver_each(orders)
        return ResendResult(requeued=len(orders), delivered=delivered, failed=failed)

    def close(self) -> None:
        self._sender.close()


class OutboxDispatcher(ABC):
    """Неблокирующий запуск немедленной доставки поручений сразу после коммита."""

    @abstractmethod
    def dispatch(self, orders: Sequence[OutboxOrderDTO]) -> None:
        """Поставить поручения на немедленную отправку, не задерживая ответ клиенту."""

    @abstractmethod
    def close(self) -> None:
        """Остановить фоновый пул и закрыть ресурсы доставки."""


class BackgroundOutboxDispatcher(OutboxDispatcher):
    """Отправляет поручения в фоновом пуле потоков сразу после коммита транзакции."""

    def __init__(self, delivery: OutboxDelivery, *, max_workers: int = 4) -> None:
        self._delivery = delivery
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="auth-outbox"
        )

    def dispatch(self, orders: Sequence[OutboxOrderDTO]) -> None:
        for order in orders:
            try:
                self._executor.submit(self._run, order)
            except RuntimeError:
                # Пул останавливается: поручение в БД и его доставит задача Celery.
                logger.warning(
                    "outbox dispatcher stopped; order left for periodic retry",
                    extra={"client_id": order.client_id, "order_id": order.id},
                )

    def _run(self, order: OutboxOrderDTO) -> None:
        try:
            self._delivery.deliver_order(order)
        except Exception:
            logger.exception(
                "background outbox delivery failed",
                extra={"client_id": order.client_id, "order_id": order.id},
            )

    def close(self, *, wait: bool = False) -> None:
        self._executor.shutdown(wait=wait, cancel_futures=not wait)
        self._delivery.close()
