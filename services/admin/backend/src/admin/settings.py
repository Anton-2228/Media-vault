from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки backend сервиса администрирования из переменных окружения ADMIN_*."""

    model_config = SettingsConfigDict(env_prefix="ADMIN_")

    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
