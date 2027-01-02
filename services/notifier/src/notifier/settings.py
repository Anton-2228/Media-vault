from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса-нотифайера из переменных окружения NOTIFIER_*."""

    model_config = SettingsConfigDict(env_prefix="NOTIFIER_")

    database_url: str
    database_connect_timeout: int = Field(5, ge=1)
    # Брокеры кафки через запятую.
    kafka_bootstrap_servers: str = "kafka:9092"
    # Предел размера сообщения. Тот же, что у брокера, топиков и продьюсеров, по умолчанию 16 МБ.
    kafka_max_message_bytes: int = Field(16 * 1024**2, ge=1024)
    # Топик уведомлений от сервиса подписок (SUBSCRIPTIONS_NOTIFICATIONS_TOPIC).
    notifications_topic: str = "notifications"
    # Группа консьюмеров: экземпляры сервиса делят партиции уведомлений между собой.
    consumer_group: str = "notifier"
    # Redis для сигналов pub/sub между экземплярами (и Celery в 6.2д). Своя база 2.
    redis_url: str = "redis://redis:6379/2"
    # Таймаут операций публикации и проверки подписки в Redis, секунды.
    redis_timeout: float = Field(2.0, gt=0)
    # Интервал проверки активности подписки Redis pub/sub (PING), секунды.
    redis_health_check_interval: float = Field(5.0, gt=0)
    # Пауза перед повторной попыткой подписки на Redis после обрыва, секунды.
    redis_reconnect_delay: float = Field(1.0, gt=0)
    # Начальный интервал ретрая (первый повтор после неудачной попытки), секунды.
    retry_initial_interval_seconds: int = Field(60, ge=1)
    # Предел одновременных WebSocket-соединений одного сервиса-пользователя на экземпляр.
    max_connections_per_client: int = Field(10, ge=1)
    # Предел размера входящего WebSocket-сообщения от сервиса-пользователя, 4 КБ.
    ws_max_message_bytes: int = Field(4096, ge=1)
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
