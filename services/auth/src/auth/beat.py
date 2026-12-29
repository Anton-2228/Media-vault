"""Точка входа beat: `celery -A auth.beat beat`.

Beat только ставит задачи по расписанию в очередь, поэтому к PostgreSQL и получателям не ходит.
"""

from celery import signals

from auth.logs import configure_logging
from auth.settings import CelerySettings
from auth.tasks import create_celery

settings = CelerySettings()
app = create_celery(settings)


@signals.setup_logging.connect
def _configure_logging(**_: object) -> None:
    # Обработчик этого сигнала заменяет собственную настройку логов Celery: записи идут в json.
    configure_logging(settings.log_level)
