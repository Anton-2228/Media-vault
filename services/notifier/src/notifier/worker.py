"""Точка входа воркера Celery: `celery -A notifier.worker worker`."""

from celery import signals
from prometheus_client import start_http_server

from notifier.database.postgres import PostgresNotifierDatabase
from notifier.logs import configure_logging
from notifier.settings import WorkerSettings
from notifier.signals import RedisSignalPublisher
from notifier.tasks import create_celery, register_tasks

settings = WorkerSettings()
configure_logging(settings.log_level)
database = PostgresNotifierDatabase(
    settings.database_url, connect_timeout=settings.database_connect_timeout
)
signal_publisher = RedisSignalPublisher(settings.redis_url, timeout=settings.redis_timeout)
app = create_celery(settings)
register_tasks(app, settings, database, signal_publisher)


@signals.setup_logging.connect
def _configure_logging(**_: object) -> None:
    # Обработчик этого сигнала заменяет собственную настройку логов Celery: записи идут в json.
    configure_logging(settings.log_level)


@signals.worker_init.connect
def _serve_metrics(**_: object) -> None:
    # Метрики задач отдает сам воркер, на том же адресе, что у сервиса в своем контейнере.
    start_http_server(settings.port, addr=settings.host)


@signals.worker_shutdown.connect
def _close_resources(**_: object) -> None:
    signal_publisher.close()
    database.close()
