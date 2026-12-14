"""Фоновые задачи сервиса доступа: приложение Celery и его периодические задачи.

Правила — раздел «ФОНОВЫЕ ЗАДАЧИ» спецификации. Задача берет из базы знаний то, что требует
действия, и выполняет его примитивом обертки, поэтому повторный запуск ничего не ломает.
"""

import logging

from celery import Celery

from access.settings import Settings
from access.wrapper_client import WrapperClient

logger = logging.getLogger(__name__)

# Своя очередь в общем Redis: задачи сервиса не видны другим сервисам.
QUEUE = "access"


def create_celery(settings: Settings, wrapper: WrapperClient) -> Celery:
    app = Celery("access", broker=settings.redis_url, set_as_current=False)
    app.conf.update(
        task_default_queue=QUEUE,
        # Подтверждение после выполнения: задачу, прерванную падением воркера, брокер выдаст снова.
        task_acks_late=True,
        # Результаты задач никто не читает.
        task_ignore_result=True,
        # Воркер стартует и без Redis и ждет его, как требуют правила автономности.
        broker_connection_retry_on_startup=True,
        beat_schedule={
            "delete-expired-operation-ids": {
                "task": "access.delete_expired_operation_ids",
                "schedule": settings.expired_ids_cleanup_interval,
            },
        },
    )

    # Не общая задача: иначе замыкание с клиентом обертки попало бы во все приложения Celery.
    @app.task(name="access.delete_expired_operation_ids", shared=False)
    def delete_expired_operation_ids() -> None:
        deleted = wrapper.delete_expired_operation_ids()
        logger.info("expired operation ids deleted", extra={"deleted": deleted})

    return app
