"""Фоновые задачи сервиса-нотифайера: приложение Celery и его периодические задачи."""

import logging
from datetime import datetime
from uuid import UUID

from celery import Celery

from notifier.database.dto import NotificationDTO
from notifier.database.interface import DEFAULT_BATCH_SIZE, NotifierDatabase
from notifier.metrics import NOTIFICATIONS_UNDELIVERED
from notifier.settings import CelerySettings, WorkerSettings
from notifier.signals import SignalPublisher, SignalPublishError

logger = logging.getLogger(__name__)
QUEUE = "notifier"


def _expired_log_context(note: NotificationDTO) -> dict[str, object]:
    ctx: dict[str, object] = {
        "client_id": str(note.subscriber_id),
        "notification_id": str(note.id),
        "notification_type": note.type,
    }
    if (op_id := note.payload.get("operation_id")) is not None:
        ctx["operation_id"] = str(op_id)
    return ctx


def dispatch_due_signals(
    database: NotifierDatabase,
    signals: SignalPublisher,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    now: datetime | None = None,
) -> int:
    """Разослать порциями сигнал получателям, у которых наступило время попытки доставки."""
    sent = 0
    cursor: UUID | None = None
    while True:
        subscribers = database.list_due_subscribers(
            limit=batch_size, after_subscriber_id=cursor, now=now
        )
        if not subscribers:
            return sent
        for subscriber_id in subscribers:
            try:
                signals.publish_notifications_ready(subscriber_id)
            except SignalPublishError as error:
                logger.warning(
                    "failed to publish notifications-ready signal",
                    extra={"client_id": str(subscriber_id), "error": str(error)},
                )
            except Exception:
                logger.exception(
                    "unexpected error publishing notifications-ready signal",
                    extra={"client_id": str(subscriber_id)},
                )
            else:
                sent += 1
        if len(subscribers) < batch_size:
            return sent
        cursor = subscribers[-1]


def expire_overdue_notifications(
    database: NotifierDatabase,
    *,
    max_delivery_seconds: int,
    batch_size: int = DEFAULT_BATCH_SIZE,
    now: datetime | None = None,
) -> int:
    """Перевести порциями ожидающие уведомления старше общего срока доставки в `undelivered`."""
    total = 0
    while True:
        expired = database.expire_old_notifications(
            max_delivery_seconds=max_delivery_seconds, limit=batch_size, now=now
        )
        for note in expired:
            NOTIFICATIONS_UNDELIVERED.inc()
            logger.error("notification delivery expired", extra=_expired_log_context(note))
        total += len(expired)
        if len(expired) < batch_size:
            return total


def create_celery(settings: CelerySettings) -> Celery:
    """Приложение Celery с настройками и расписанием для beat и воркера."""
    app = Celery("notifier", broker=settings.redis_url, set_as_current=False)
    app.conf.update(
        task_default_queue=QUEUE,
        task_acks_late=True,  # подтверждение после выполнения: падение не теряет задачу
        task_ignore_result=True,
        broker_connection_retry_on_startup=True,
        worker_pool="threads",  # пул БД, клиент Redis и счетчики метрик живут в одном процессе
        beat_schedule={
            "signal-due-notifications": {
                "task": "notifier.signal_due_notifications",
                "schedule": settings.signal_check_interval,
            },
            "expire-old-notifications": {
                "task": "notifier.expire_old_notifications",
                "schedule": settings.expire_check_interval,
            },
        },
    )
    return app


def register_tasks(
    app: Celery,
    settings: WorkerSettings,
    database: NotifierDatabase,
    signals: SignalPublisher,
) -> None:
    """Зарегистрировать периодические задачи воркера на данном приложении Celery."""

    @app.task(name="notifier.signal_due_notifications", shared=False)
    def signal_due_notifications() -> int:
        return dispatch_due_signals(database, signals, batch_size=settings.signal_batch_size)

    @app.task(name="notifier.expire_old_notifications", shared=False)
    def expire_old_notifications() -> int:
        return expire_overdue_notifications(
            database,
            max_delivery_seconds=settings.max_delivery_duration_seconds,
            batch_size=settings.expire_batch_size,
        )
