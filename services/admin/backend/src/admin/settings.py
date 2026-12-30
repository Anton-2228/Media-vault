from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки backend сервиса администрирования из переменных окружения ADMIN_*."""

    model_config = SettingsConfigDict(env_prefix="ADMIN_")

    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
    # Директория собранного React-приложения (должна содержать index.html).
    static_dir: Path | None = None
    # Адрес внутреннего API сервиса авторизации и таймаут запросов к нему, секунды.
    auth_url: str = "http://auth:8000"
    auth_timeout: float = Field(10.0, gt=0)
    # Ключ подписи cookie сессии администратора (HMAC-SHA-256), не короче 32 байт.
    session_key: SecretStr = Field(min_length=32)
    # Срок жизни сессии администратора, секунды.
    session_ttl: int = Field(28800, ge=1)
    session_cookie_name: str = "admin_session"
    # Флаг Secure на cookie сессии; включать при работе за TLS (Kubernetes).
    session_cookie_secure: bool = False
    # Ограничение попыток входа: не более 5 неудачных за минуту, затем блокировка на 15 минут.
    login_max_failures: int = Field(5, ge=1)
    login_window_seconds: float = Field(60.0, gt=0)
    login_block_seconds: float = Field(900.0, gt=0)
    # Доверять ли X-Forwarded-For (включать только за доверенным прокси).
    trust_proxy_headers: bool = False
