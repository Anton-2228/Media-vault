import uvicorn

from auth.database.postgres import PostgresAuthDatabase
from auth.logs import configure_logging
from auth.main import create_app
from auth.settings import Settings

settings = Settings()
configure_logging(settings.log_level)
database = PostgresAuthDatabase(settings.database_url, settings.database_connect_timeout)
app = create_app(
    database,
    token_key=settings.token_key.get_secret_value().encode("utf-8"),
    token_ttl=settings.token_ttl,
    recovery_mode=settings.recovery_mode,
)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    app,
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
