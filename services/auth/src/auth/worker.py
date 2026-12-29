"""Точка входа воркера Celery: `celery -A auth.worker worker`."""

from celery import signals
from prometheus_client import start_http_server

from auth.database.postgres import PostgresAuthDatabase
from auth.logs import configure_logging
from auth.outbox import OutboxDelivery
from auth.settings import WorkerSettings
from auth.tasks import create_celery, register_tasks

settings = WorkerSettings()
configure_logging(settings.log_level)
database = PostgresAuthDatabase(settings.database_url, settings.database_connect_timeout)
delivery = OutboxDelivery.from_settings(database, settings)
app = create_celery(settings)
register_tasks(app, settings, database, delivery)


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
    delivery.close()
    database.close()
