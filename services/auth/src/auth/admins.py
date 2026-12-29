import logging
from uuid import uuid4

from auth.database.dto import AdminDTO
from auth.database.interface import AuthDatabase
from auth.security import DUMMY_SCRYPT_HASH, SecretHasher

logger = logging.getLogger(__name__)


class AdminInvalidCredentialsError(Exception):
    """Неверное имя пользователя или пароль администратора."""


class AdminsService:
    """Бизнес-логика учетных записей администраторов и их входа."""

    def __init__(self, database: AuthDatabase, hasher: SecretHasher) -> None:
        self._database = database
        self._hasher = hasher

    def ensure_initial_admin(self, *, username: str, password: str) -> tuple[AdminDTO, bool]:
        """Идемпотентно создать первую учетную запись администратора при развертывании."""
        cleaned = username.strip()
        if not cleaned or not password or "\x00" in password:
            raise ValueError("initial admin username and password must be valid and non-empty")
        admin, created = self._database.create_admin_if_absent(
            admin_id=uuid4(), username=cleaned, password_hash=self._hasher.hash(password)
        )
        event = "initial admin created" if created else "initial admin already exists"
        logger.info(event, extra={"admin_id": admin.id, "username": admin.username})
        return admin, created

    def authenticate(self, *, username: str, password: str) -> AdminDTO:
        """Проверить учетные данные администратора. Пароль никогда не пишется в лог."""
        admin = self._database.get_admin_by_username(username)
        if admin is None:
            self._hasher.verify(password, DUMMY_SCRYPT_HASH)
            logger.warning("admin login failed", extra={"username": username})
            raise AdminInvalidCredentialsError()
        if not self._hasher.verify(password, admin.password_hash):
            logger.warning(
                "admin login failed", extra={"admin_id": admin.id, "username": admin.username}
            )
            raise AdminInvalidCredentialsError()
        logger.info(
            "admin login succeeded", extra={"admin_id": admin.id, "username": admin.username}
        )
        return admin
