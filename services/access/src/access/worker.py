"""Точка входа Celery: `celery -A access.worker worker` и `celery -A access.worker beat`."""

import httpx2 as httpx
from celery import signals

from access.logs import configure_logging
from access.settings import Settings
from access.tasks import create_celery
from access.wrapper_client import HttpWrapperClient

settings = Settings()
# Клиент создается до форка воркеров, но соединения открывает каждый процесс-исполнитель свои.
wrapper = HttpWrapperClient(httpx.Client(base_url=settings.wrapper_url, timeout=10))
app = create_celery(settings, wrapper)


@signals.setup_logging.connect
def _configure_logging(**_: object) -> None:
    # Обработчик этого сигнала заменяет собственную настройку логов Celery: записи идут в json.
    configure_logging(settings.log_level)
