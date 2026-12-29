"""Идемпотентное создание первой учетной записи администратора при развертывании."""

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from auth.admins import AdminsService
from auth.database.postgres import PostgresAuthDatabase
from auth.logs import configure_logging
from auth.security import ScryptSecretHasher


class InitAdminSettings(BaseSettings):
    """Переменные окружения команды создания первого администратора."""

    model_config = SettingsConfigDict(env_prefix="AUTH_")

    database_url: str
    database_connect_timeout: int = 5
    log_level: str = "INFO"
    initial_admin_username: str | None = None
    initial_admin_password: SecretStr | None = None


def main() -> None:
    settings = InitAdminSettings()
    configure_logging(settings.log_level)
    if not settings.initial_admin_username and settings.initial_admin_password is None:
        return
    if not settings.initial_admin_username or settings.initial_admin_password is None:
        raise ValueError("AUTH_INITIAL_ADMIN_USERNAME and AUTH_INITIAL_ADMIN_PASSWORD must match")
    database = PostgresAuthDatabase(settings.database_url, settings.database_connect_timeout)
    try:
        AdminsService(database, ScryptSecretHasher()).ensure_initial_admin(
            username=settings.initial_admin_username,
            password=settings.initial_admin_password.get_secret_value(),
        )
    finally:
        database.close()


if __name__ == "__main__":
    main()
