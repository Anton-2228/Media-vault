import uvicorn

from subscriptions.logs import configure_logging
from subscriptions.main import create_app
from subscriptions.settings import Settings

settings = Settings()
configure_logging(settings.log_level)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    create_app(settings),
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
