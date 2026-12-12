import uvicorn

from wrapper.database.postgres import PostgresDatabase
from wrapper.logs import configure_logging
from wrapper.main import create_app
from wrapper.settings import Settings

settings = Settings()
configure_logging(settings.log_level)
database = PostgresDatabase(settings.database_url, settings.database_connect_timeout)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    create_app(database),
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
