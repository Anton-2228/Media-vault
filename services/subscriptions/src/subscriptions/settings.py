from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса подписок из переменных окружения SUBSCRIPTIONS_*."""

    model_config = SettingsConfigDict(env_prefix="SUBSCRIPTIONS_")

    database_url: str
    database_connect_timeout: int = Field(5, ge=1)
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
