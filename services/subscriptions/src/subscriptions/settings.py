from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса подписок из переменных окружения SUBSCRIPTIONS_*."""

    model_config = SettingsConfigDict(env_prefix="SUBSCRIPTIONS_")

    database_url: str
    database_connect_timeout: int = Field(5, ge=1)
    # Брокеры кафки через запятую.
    kafka_bootstrap_servers: str = "kafka:9092"
    # Предел размера сообщения. Тот же, что у брокера, топиков и продьюсеров, по умолчанию 16 МБ.
    kafka_max_message_bytes: int = Field(16 * 1024**2, ge=1024)
    # Топик событий об изменениях от сервиса доступа к файлам.
    events_topic: str = "file-events"
    # Топик уведомлений для сервиса-нотифайера.
    notifications_topic: str = "notifications"
    # Группа консьюмеров: экземпляры сервиса делят партиции событий между собой.
    consumer_group: str = "subscriptions"
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
