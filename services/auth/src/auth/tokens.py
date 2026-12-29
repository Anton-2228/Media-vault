"""Подписанные bearer-token-ы сервисов-пользователей: выдача и проверка для gateway."""

import base64
import hashlib
import hmac
import json
import logging
import secrets
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import NoReturn
from uuid import UUID

from auth.database.dto import ClientState
from auth.database.interface import AuthDatabase
from auth.metrics import TOKEN_ISSUE_FAILURES, TOKEN_VERIFY_FAILURES, TOKENS_ISSUED
from auth.security import DUMMY_SCRYPT_HASH, SecretHasher

logger = logging.getLogger(__name__)
_NONCE_BYTES = 12


def _b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64decode(text: str) -> bytes:
    return base64.urlsafe_b64decode((text + "=" * (-len(text) % 4)).encode("ascii"))


@dataclass(frozen=True, slots=True)
class TokenPayload:
    """Проверенная полезная нагрузка подписанного bearer-token-а."""

    client_id: UUID
    expires_at: datetime
    token_version: int


@dataclass(frozen=True, slots=True)
class IssuedToken:
    """Выданный bearer-token и момент его истечения."""

    access_token: str
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class VerifiedToken:
    """Результат проверки bearer-token-а для заголовков gateway."""

    client_id: UUID
    client_name: str
    expires_at: datetime


class InvalidTokenError(Exception):
    """Подпись или структура bearer-token-а недействительны."""


class TokenExpiredError(InvalidTokenError):
    """Подпись bearer-token-а верна, но срок его действия истек."""

    def __init__(self, client_id: UUID) -> None:
        super().__init__("token expired")
        self.client_id = client_id


class TokenRejectedError(Exception):
    """Отказ в выдаче или проверке bearer-token-а с кодом причины для ответа API."""

    def __init__(self, code: str, *, details: dict[str, object] | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.details = details or {}


class TokenSigner(ABC):
    """Подпись и проверка подписи bearer-token-ов."""

    @abstractmethod
    def issue(
        self, *, client_id: UUID, token_version: int, now: datetime | None = None
    ) -> tuple[str, datetime]:
        """Создать подписанный токен и вернуть пару `(token, expires_at)`."""

    @abstractmethod
    def verify(self, token: str, *, now: datetime | None = None) -> TokenPayload:
        """Проверить подпись, формат и срок токена без обращения к базе данных."""


class HmacTokenSigner(TokenSigner):
    """Токен вида `<base64url(json)>.<base64url(hmac-sha256)>`."""

    def __init__(self, key: bytes, *, ttl_seconds: int = 3600) -> None:
        if len(key) < 32:
            raise ValueError("token signing key must be at least 32 bytes")
        if ttl_seconds < 1:
            raise ValueError("token ttl must be at least 1 second")
        self._key = key
        self._ttl_seconds = ttl_seconds

    def _sign(self, payload_b64: str) -> str:
        return _b64encode(hmac.digest(self._key, payload_b64.encode("ascii"), hashlib.sha256))

    def issue(
        self, *, client_id: UUID, token_version: int, now: datetime | None = None
    ) -> tuple[str, datetime]:
        exp = int((now or datetime.now(UTC)).timestamp()) + self._ttl_seconds
        payload = {
            "cid": str(client_id),
            "exp": exp,
            "ver": token_version,
            "jti": _b64encode(secrets.token_bytes(_NONCE_BYTES)),
        }
        payload_b64 = _b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        return f"{payload_b64}.{self._sign(payload_b64)}", datetime.fromtimestamp(exp, UTC)

    def verify(self, token: str, *, now: datetime | None = None) -> TokenPayload:
        if not token.isascii():
            raise InvalidTokenError()
        payload_b64, sep, signature = token.partition(".")
        if not sep or not payload_b64 or not signature or "." in signature:
            raise InvalidTokenError()
        if not hmac.compare_digest(signature, self._sign(payload_b64)):
            raise InvalidTokenError()
        try:
            data = json.loads(_b64decode(payload_b64))
            cid, exp, ver = data["cid"], data["exp"], data["ver"]
            if not isinstance(cid, str) or type(exp) is not int or type(ver) is not int:
                raise InvalidTokenError()
            client_id, expires_at = UUID(cid), datetime.fromtimestamp(exp, UTC)
        except (KeyError, ValueError, TypeError, OverflowError, OSError) as error:
            raise InvalidTokenError() from error
        if expires_at <= (now or datetime.now(UTC)):
            raise TokenExpiredError(client_id)
        return TokenPayload(client_id=client_id, expires_at=expires_at, token_version=ver)


class TokensService:
    """Выдача и проверка bearer-token-ов с учетом состояния клиента и режима восстановления."""

    def __init__(
        self,
        database: AuthDatabase,
        hasher: SecretHasher,
        signer: TokenSigner,
        *,
        recovery_mode: bool = False,
    ) -> None:
        self._database = database
        self._hasher = hasher
        self._signer = signer
        self._recovery_mode = recovery_mode

    def issue_token(self, *, client_id: UUID, secret: str) -> IssuedToken:
        """Выдать bearer-token по идентификатору и секрету. Блокировки за попытки нет."""
        if self._recovery_mode:
            self._fail_issue(client_id, "recovery_mode")

        client = self._database.get_client(client_id)
        if client is None:
            self._hasher.verify(secret, DUMMY_SCRYPT_HASH)
            self._fail_issue(client_id, "invalid_credentials")
        if client.state == ClientState.REVOKED:
            details = (
                {"reason": client.revocation_reason}
                if client.revocation_reason is not None
                else None
            )
            self._fail_issue(client_id, "client_revoked", details=details)
        if client.secret_hash is None or not self._hasher.verify(secret, client.secret_hash):
            self._fail_issue(client_id, "invalid_credentials")
        if client.state == ClientState.BLOCKED:
            self._fail_issue(client_id, "client_blocked")

        access_token, expires_at = self._signer.issue(
            client_id=client.id, token_version=client.token_version
        )
        TOKENS_ISSUED.inc()
        logger.info("bearer token issued", extra={"client_id": client.id})
        return IssuedToken(access_token=access_token, expires_at=expires_at)

    def verify_bearer_header(self, authorization: str | None) -> VerifiedToken:
        """Проверить заголовок `Authorization: Bearer <token>` для ext_authz gateway."""
        if self._recovery_mode:
            self._fail_verify("recovery_mode", code="recovery_mode")

        token = self._extract_bearer(authorization)
        try:
            payload = self._signer.verify(token)
        except TokenExpiredError as error:
            self._fail_verify("expired", client_id=error.client_id)
        except InvalidTokenError:
            self._fail_verify("invalid_token")

        client = self._database.get_client(payload.client_id)
        if client is None or client.state != ClientState.ACTIVE:
            self._fail_verify("client_not_active", client_id=payload.client_id)
        if client.token_version != payload.token_version:
            self._fail_verify("token_revoked", client_id=payload.client_id)

        return VerifiedToken(
            client_id=client.id, client_name=client.name, expires_at=payload.expires_at
        )

    def _extract_bearer(self, authorization: str | None) -> str:
        if authorization is None:
            self._fail_verify("missing_token")
        scheme, sep, token = authorization.strip().partition(" ")
        token = token.strip()
        if not sep or scheme.lower() != "bearer" or not token or any(ch.isspace() for ch in token):
            self._fail_verify("invalid_token")
        return token

    def _fail_issue(
        self, client_id: UUID, reason: str, *, details: dict[str, object] | None = None
    ) -> NoReturn:
        TOKEN_ISSUE_FAILURES.labels(reason).inc()
        logger.warning("token issuance failed", extra={"client_id": client_id, "reason": reason})
        raise TokenRejectedError(reason, details=details)

    def _fail_verify(
        self, reason: str, *, client_id: UUID | None = None, code: str = "token_invalid"
    ) -> NoReturn:
        TOKEN_VERIFY_FAILURES.labels(reason).inc()
        extra: dict[str, object] = {"reason": reason}
        if client_id is not None:
            extra["client_id"] = client_id
        logger.warning("bearer token verification failed", extra=extra)
        raise TokenRejectedError(code)
