import uvicorn

from notifier.database.postgres import PostgresNotifierDatabase
from notifier.logs import configure_logging
from notifier.main import create_app
from notifier.settings import Settings

settings = Settings()
configure_logging(settings.log_level)
database = PostgresNotifierDatabase(
    settings.database_url, connect_timeout=settings.database_connect_timeout
)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    create_app(database),
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
