"""Точка входа beat: `celery -A access.beat beat`. Beat только ставит задачи по расписанию в
очередь, поэтому клиентов обертки и кафки не создает."""

from celery import signals

from access.logs import configure_logging
from access.settings import Settings
from access.tasks import create_celery

settings = Settings()
app = create_celery(settings)


@signals.setup_logging.connect
def _configure_logging(**_: object) -> None:
    # Обработчик этого сигнала заменяет собственную настройку логов Celery: записи идут в json.
    configure_logging(settings.log_level)
