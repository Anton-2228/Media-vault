"""Точка входа воркера Celery: `celery -A access.worker worker`."""

import httpx2 as httpx
from celery import signals
from prometheus_client import start_http_server

from access.kafka import KafkaProducer
from access.logs import configure_logging
from access.owner import OwnerActions
from access.settings import Settings
from access.tasks import create_celery, register_tasks
from access.wrapper_client import HttpWrapperClient

settings = Settings()
# До продьюсера кафки: его записи идут через json-форматтер с первой.
configure_logging(settings.log_level)
wrapper = HttpWrapperClient(httpx.Client(base_url=settings.wrapper_url, timeout=10))
producer = KafkaProducer(settings.kafka_bootstrap_servers, settings.kafka_max_message_bytes)
app = create_celery(settings)
register_tasks(app, settings, wrapper, OwnerActions.from_settings(wrapper, producer, settings))


@signals.setup_logging.connect
def _configure_logging(**_: object) -> None:
    # Обработчик этого сигнала заменяет собственную настройку логов Celery: записи идут в json.
    configure_logging(settings.log_level)


@signals.worker_init.connect
def _serve_metrics(**_: object) -> None:
    # Метрики задач отдает сам воркер, на том же адресе, что у сервиса в своем контейнере.
    start_http_server(settings.port, addr=settings.host)
