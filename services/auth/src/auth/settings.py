from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class CelerySettings(BaseSettings):
    """Настройки планировщика Celery beat из переменных окружения AUTH_*."""

    model_config = SettingsConfigDict(env_prefix="AUTH_")

    # Брокер Celery. Свой номер базы в общем Redis, см. services/redis/README.md.
    redis_url: str = "redis://redis:6379/1"
    # Интервал периодической задачи доставки исходящих поручений, секунды.
    outbox_check_interval: float = Field(10.0, gt=0)
    # Интервал периодической задачи удаления давно отклоненных и выданных заявок, секунды.
    applications_cleanup_interval: float = Field(3600.0, gt=0)
    log_level: str = "INFO"


class WorkerSettings(CelerySettings):
    """Настройки воркера Celery и команды переотправки поручений."""

    database_url: str
    database_connect_timeout: int = 5
    # Адреса получателей исходящих поручений.
    subscriptions_url: str = "http://subscriptions:8000"
    notifier_url: str = "http://notifier:8000"
    # Таймаут HTTP-запроса доставки поручения получателю, секунды.
    outbox_request_timeout: float = Field(10.0, gt=0)
    # Размер порции поручений, выбираемых периодической задачей за один запуск.
    outbox_batch_size: int = Field(50, ge=1)
    # Начальный и максимальный интервалы между попытками доставки поручения, секунды.
    outbox_retry_delay: float = Field(30.0, gt=0)
    outbox_retry_max_delay: float = Field(600.0, gt=0)
    # Срок, после которого недоставленное поручение дает ERROR и рост метрики, секунды.
    outbox_overdue_threshold: float = Field(3600.0, gt=0)
    # Срок хранения отклоненных и выданных заявок до удаления, секунды (30 суток).
    applications_retention_seconds: float = Field(30 * 24 * 3600, gt=0)
    host: str = "127.0.0.1"
    port: int = 8000


class Settings(WorkerSettings):
    """Настройки HTTP-сервиса авторизации из переменных окружения AUTH_*."""

    # Ключ подписи bearer-token-ов (HMAC-SHA-256). Есть только у сервиса авторизации.
    token_key: SecretStr = Field(min_length=32)
    # Срок жизни bearer-token-а в секундах.
    token_ttl: int = Field(3600, ge=1)
    # Режим восстановления после отката БД: отклоняет выдачу и проверку токенов.
    recovery_mode: bool = False
