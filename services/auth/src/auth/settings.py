from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса из переменных окружения AUTH_*."""

    model_config = SettingsConfigDict(env_prefix="AUTH_")

    database_url: str
    database_connect_timeout: int = 5
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
