"""Фоновые задачи сервиса обработки: приложение Celery и одноразовая задача сканирования.

Правила — раздел «ФОНОВЫЕ ЗАДАЧИ» спецификации: у сервиса своя очередь в общем Redis,
подтверждение после выполнения (`acks_late`), beat не нужен — задача ставится при запуске
сервиса.
"""

import logging
import threading

from celery import Celery

from processing.scanner import IndexScanner
from processing.settings import Settings
from processing.wrapper_client import WrapperUnavailableError

logger = logging.getLogger(__name__)

# Своя очередь в общем Redis: задачи сервиса не видны другим сервисам.
QUEUE = "processing"
REBUILD_INDEX_TASK = "processing.rebuild_index"


def create_celery(settings: Settings) -> Celery:
    """Приложение Celery с настройками очереди и брокера."""
    app = Celery("processing", broker=settings.redis_url, set_as_current=False)
    app.conf.update(
        task_default_queue=QUEUE,
        # Подтверждение после выполнения: задачу, прерванную падением воркера, брокер выдаст снова.
        task_acks_late=True,
        # Результаты задач никто не читает.
        task_ignore_result=True,
        # Воркер стартует и без Redis и ждет его, как требуют правила автономности.
        broker_connection_retry_on_startup=True,
        # Потоки, а не процессы: счетчики и шкалы хода сканирования живут в процессе, который
        # отдает метрики.
        worker_pool="threads",
    )
    return app


def register_tasks(app: Celery, scanner: IndexScanner) -> None:
    # Задача не общая: иначе замыкание со сканером попало бы во все приложения Celery.
    @app.task(
        name=REBUILD_INDEX_TASK,
        shared=False,
        autoretry_for=(WrapperUnavailableError,),
        retry_backoff=True,
        retry_backoff_max=60,
        max_retries=None,
    )
    def rebuild_index(*, force: bool = False) -> None:
        scanner.scan(force=force)


def enqueue_startup_scan(
    app: Celery, *, force: bool, stopped: threading.Event, retry_delay: float = 5.0
) -> threading.Thread:
    """Поставить одноразовую задачу сканирования при запуске в фоне. Если Redis недоступен,
    повторяет попытку до его появления или остановки сервиса, не блокируя запуск."""

    def send() -> None:
        while not stopped.is_set():
            try:
                app.send_task(REBUILD_INDEX_TASK, kwargs={"force": force})
                logger.info("startup index scan enqueued", extra={"force": force})
                return
            except Exception as error:
                logger.warning(
                    "failed to enqueue startup index scan, retrying",
                    extra={"error": str(error)},
                )
                stopped.wait(retry_delay)

    thread = threading.Thread(target=send, name="startup-scan", daemon=True)
    thread.start()
    return thread
