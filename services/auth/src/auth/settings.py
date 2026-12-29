from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса из переменных окружения AUTH_*."""

    model_config = SettingsConfigDict(env_prefix="AUTH_")

    database_url: str
    database_connect_timeout: int = 5
    # Ключ подписи bearer-token-ов (HMAC-SHA-256). Есть только у сервиса авторизации.
    token_key: SecretStr = Field(min_length=32)
    # Срок жизни bearer-token-а в секундах.
    token_ttl: int = Field(3600, ge=1)
    # Режим восстановления после отката БД: отклоняет выдачу и проверку токенов.
    recovery_mode: bool = False
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
