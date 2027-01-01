import uvicorn

from subscriptions.database.postgres import PostgresSubscriptionsDatabase
from subscriptions.kafka import KafkaProducer
from subscriptions.logs import configure_logging
from subscriptions.main import create_app
from subscriptions.settings import Settings

settings = Settings()
configure_logging(settings.log_level)
database = PostgresSubscriptionsDatabase(settings.database_url, settings.database_connect_timeout)
producer = KafkaProducer(settings.kafka_bootstrap_servers, settings.kafka_max_message_bytes)
app = create_app(database, producer, settings, consume_events=True)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    app,
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
