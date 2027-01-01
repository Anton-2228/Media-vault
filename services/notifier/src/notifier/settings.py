from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса-нотифайера из переменных окружения NOTIFIER_*."""

    model_config = SettingsConfigDict(env_prefix="NOTIFIER_")

    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
