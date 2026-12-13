from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса из переменных окружения WRAPPER_*."""

    model_config = SettingsConfigDict(env_prefix="WRAPPER_")

    database_url: str
    database_connect_timeout: int = 5
    # Реализация модуля файлового хранилища. Реализацию для Seafile добавит шаг 7.2.
    storage_backend: Literal["local"] = "local"
    # Корень хранилища на локальном диске. Сервис его не создает: без корня хранилище недоступно.
    storage_root: Path
    # Сервис доступа к файлам, которому обертка сообщает результат передачи.
    access_url: str = "http://access:8000"
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
