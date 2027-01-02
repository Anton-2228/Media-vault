import uvicorn

from notifier.database.postgres import PostgresNotifierDatabase
from notifier.logs import configure_logging
from notifier.main import create_app
from notifier.settings import Settings
from notifier.signals import RedisSignalPublisher

settings = Settings()
configure_logging(settings.log_level)
database = PostgresNotifierDatabase(
    settings.database_url, connect_timeout=settings.database_connect_timeout
)
signals = RedisSignalPublisher(settings.redis_url, timeout=settings.redis_timeout)
app = create_app(database, signals, settings, consume_notifications=True, subscribe_signals=True)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    app,
    host=settings.host,
    port=settings.port,
    ws_max_size=settings.ws_max_message_bytes,
    log_config=None,
    access_log=False,
)
