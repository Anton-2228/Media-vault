import base64
import hashlib
import hmac
import secrets
from abc import ABC, abstractmethod

# 32 случайных байта — 256 бит энтропии (минимум по спецификации).
_SECRET_BYTES = 32
_SALT_BYTES = 16
_SCRYPT_N, _SCRYPT_R, _SCRYPT_P, _SCRYPT_DKLEN = 16384, 8, 1, 32
_SCRYPT_MAXMEM = 32 * 1024 * 1024
_ALGORITHM = "scrypt"
# Фиктивный хеш для выравнивания времени ответа при несуществующем пользователе/клиенте.
DUMMY_SCRYPT_HASH = (
    f"{_ALGORITHM}${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}"
    "$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
)


class SecretHasher(ABC):
    """Генерация случайных секретов и их одностороннее хеширование."""

    @abstractmethod
    def generate_secret(self) -> str:
        """Сгенерировать случайный секрет длиной не менее 256 бит."""

    @abstractmethod
    def hash(self, secret: str) -> str:
        """Вернуть соленый хеш секрета для хранения в базе данных."""

    @abstractmethod
    def verify(self, secret: str, secret_hash: str) -> bool:
        """Проверить секрет против сохраненного хеша за постоянное время."""


class ScryptSecretHasher(SecretHasher):
    """Хеширование секретов и паролей с помощью scrypt из стандартной библиотеки."""

    def generate_secret(self) -> str:
        return secrets.token_urlsafe(_SECRET_BYTES)

    def hash(self, secret: str) -> str:
        salt = secrets.token_bytes(_SALT_BYTES)
        digest = hashlib.scrypt(
            secret.encode("utf-8"),
            salt=salt,
            n=_SCRYPT_N,
            r=_SCRYPT_R,
            p=_SCRYPT_P,
            maxmem=_SCRYPT_MAXMEM,
            dklen=_SCRYPT_DKLEN,
        )
        salt_b64 = base64.urlsafe_b64encode(salt).decode("ascii")
        digest_b64 = base64.urlsafe_b64encode(digest).decode("ascii")
        return f"{_ALGORITHM}${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}${salt_b64}${digest_b64}"

    def verify(self, secret: str, secret_hash: str) -> bool:
        parts = secret_hash.split("$")
        if len(parts) != 6 or parts[0] != _ALGORITHM:
            return False
        try:
            n, r, p = int(parts[1]), int(parts[2]), int(parts[3])
            salt = base64.urlsafe_b64decode(parts[4].encode("ascii"))
            expected = base64.urlsafe_b64decode(parts[5].encode("ascii"))
            if not expected:
                return False
            actual = hashlib.scrypt(
                secret.encode("utf-8"),
                salt=salt,
                n=n,
                r=r,
                p=p,
                maxmem=max(_SCRYPT_MAXMEM, 256 * n * r),
                dklen=len(expected),
            )
        except ValueError:
            return False
        return hmac.compare_digest(actual, expected)
