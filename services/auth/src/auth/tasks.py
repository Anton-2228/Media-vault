"""Фоновые задачи сервиса авторизации: приложение Celery и его периодические задачи."""

import logging

from celery import Celery

from auth.database.interface import AuthDatabase
from auth.outbox import OutboxDelivery
from auth.settings import CelerySettings, WorkerSettings

logger = logging.getLogger(__name__)
QUEUE = "auth"


def create_celery(settings: CelerySettings) -> Celery:
    """Приложение Celery с настройками и расписанием для beat и воркера."""
    app = Celery("auth", broker=settings.redis_url, set_as_current=False)
    app.conf.update(
        task_default_queue=QUEUE,
        task_acks_late=True,  # подтверждение после выполнения: падение не теряет задачу
        task_ignore_result=True,
        broker_connection_retry_on_startup=True,
        worker_pool="threads",  # пул БД и счетчики метрик живут в одном процессе
        beat_schedule={
            "deliver-outbox-orders": {
                "task": "auth.deliver_outbox_orders",
                "schedule": settings.outbox_check_interval,
            },
            "delete-old-applications": {
                "task": "auth.delete_old_applications",
                "schedule": settings.applications_cleanup_interval,
            },
        },
    )
    return app


def register_tasks(
    app: Celery, settings: WorkerSettings, database: AuthDatabase, delivery: OutboxDelivery
) -> None:
    """Зарегистрировать периодические задачи воркера на данном приложении Celery."""

    @app.task(name="auth.deliver_outbox_orders", shared=False)
    def deliver_outbox_orders() -> int:
        return delivery.deliver_due_batch()

    @app.task(name="auth.delete_old_applications", shared=False)
    def delete_old_applications() -> int:
        deleted = database.delete_old_applications(
            older_than_seconds=settings.applications_retention_seconds
        )
        logger.info("old applications deleted", extra={"deleted": deleted})
        return deleted
