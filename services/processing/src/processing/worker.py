"""Точка входа воркера Celery: `celery -A processing.worker worker`."""

import httpx2 as httpx
from celery import signals
from prometheus_client import start_http_server

from processing.logs import configure_logging
from processing.scanner import IndexScanner
from processing.settings import Settings
from processing.tasks import create_celery, register_tasks
from processing.wrapper_client import HttpWrapperClient

settings = Settings()
configure_logging(settings.log_level)
wrapper = HttpWrapperClient(httpx.Client(base_url=settings.wrapper_url, timeout=30))
app = create_celery(settings)
register_tasks(app, IndexScanner(wrapper))


@signals.setup_logging.connect
def _configure_logging(**_: object) -> None:
    # Обработчик этого сигнала заменяет собственную настройку логов Celery: записи идут в json.
    configure_logging(settings.log_level)


@signals.worker_init.connect
def _serve_metrics(**_: object) -> None:
    # Метрики хода сканирования отдает сам воркер, на том же адресе, что у сервиса в своем
    # контейнере.
    start_http_server(settings.port, addr=settings.host)
