from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class CelerySettings(BaseSettings):
    """Настройки планировщика Celery beat из переменных окружения NOTIFIER_*."""

    model_config = SettingsConfigDict(env_prefix="NOTIFIER_")

    # Redis для сигналов pub/sub между экземплярами и брокера Celery (база 2).
    redis_url: str = "redis://redis:6379/2"
    # Интервал задачи рассылки сигналов по сервисам-пользователям с наступившей попыткой, с.
    signal_check_interval: float = Field(10.0, gt=0)
    # Интервал задачи перевода просроченных уведомлений в «не доставлено», секунды.
    expire_check_interval: float = Field(60.0, gt=0)
    log_level: str = "INFO"


class WorkerSettings(CelerySettings):
    """Настройки воркера Celery из переменных окружения NOTIFIER_*."""

    database_url: str
    database_connect_timeout: int = Field(5, ge=1)
    # Таймаут операций публикации и проверки подписки в Redis, секунды.
    redis_timeout: float = Field(2.0, gt=0)
    # Размер порции сервисов-пользователей при периодической рассылке сигналов.
    signal_batch_size: int = Field(100, ge=1)
    # Размер порции уведомлений при переводе просроченных в «не доставлено».
    expire_batch_size: int = Field(100, ge=1)
    # Общий срок доставки от получения уведомления до перевода в «не доставлено» (неделя), с.
    max_delivery_duration_seconds: int = Field(7 * 24 * 3600, ge=1)
    host: str = "127.0.0.1"
    port: int = 8000


class Settings(WorkerSettings):
    """Настройки HTTP/WebSocket-сервиса-нотифайера из переменных окружения NOTIFIER_*."""

    # Брокеры кафки через запятую.
    kafka_bootstrap_servers: str = "kafka:9092"
    # Предел размера сообщения. Тот же, что у брокера, топиков и продьюсеров, по умолчанию 16 МБ.
    kafka_max_message_bytes: int = Field(16 * 1024**2, ge=1024)
    # Топик уведомлений от сервиса подписок (SUBSCRIPTIONS_NOTIFICATIONS_TOPIC).
    notifications_topic: str = "notifications"
    # Группа консьюмеров: экземпляры сервиса делят партиции уведомлений между собой.
    consumer_group: str = "notifier"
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
