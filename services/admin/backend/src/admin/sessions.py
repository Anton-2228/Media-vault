"""Сессии администратора на базе подписанной HMAC-SHA-256 HttpOnly cookie."""

import base64
import hashlib
import hmac
import json
import secrets
import threading
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from admin.auth_client import AdminIdentity

_NONCE_BYTES = 16


def _b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64decode(text: str) -> bytes:
    return base64.urlsafe_b64decode((text + "=" * (-len(text) % 4)).encode("ascii"))


@dataclass(frozen=True, slots=True)
class AdminSession:
    """Проверенная сессия администратора."""

    admin_id: UUID
    username: str
    session_id: str
    expires_at: datetime


class InvalidSessionError(Exception):
    """Cookie сессии отсутствует, подделана, истекла или завершена выходом."""


class SessionManager(ABC):
    """Создание, проверка и завершение сессии администратора."""

    @abstractmethod
    def create(self, admin: AdminIdentity) -> tuple[str, AdminSession]: ...
    @abstractmethod
    def verify(self, token: str) -> AdminSession: ...
    @abstractmethod
    def revoke(self, token: str) -> None: ...


class HmacSessionManager(SessionManager):
    """Подписанная cookie `<base64url(json)>.<base64url(hmac-sha256)>` с отзывом при logout."""

    def __init__(
        self, key: bytes, *, ttl_seconds: int = 28800, clock: Callable[[], datetime] | None = None
    ) -> None:
        if len(key) < 32:
            raise ValueError("session signing key must be at least 32 bytes")
        if ttl_seconds < 1:
            raise ValueError("session ttl must be at least 1 second")
        self._key = key
        self._ttl_seconds = ttl_seconds
        self._clock = clock or (lambda: datetime.now(UTC))
        self._lock = threading.Lock()
        self._revoked: dict[str, datetime] = {}

    def _sign(self, payload_b64: str) -> str:
        return _b64encode(hmac.digest(self._key, payload_b64.encode("ascii"), hashlib.sha256))

    def create(self, admin: AdminIdentity) -> tuple[str, AdminSession]:
        exp = int(self._clock().timestamp()) + self._ttl_seconds
        sid = _b64encode(secrets.token_bytes(_NONCE_BYTES))
        payload = {"aid": str(admin.admin_id), "usr": admin.username, "exp": exp, "jti": sid}
        payload_b64 = _b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        session = AdminSession(
            admin_id=admin.admin_id,
            username=admin.username,
            session_id=sid,
            expires_at=datetime.fromtimestamp(exp, UTC),
        )
        return f"{payload_b64}.{self._sign(payload_b64)}", session

    def verify(self, token: str) -> AdminSession:
        session = self._decode(token)
        now = self._clock()
        if session.expires_at <= now:
            raise InvalidSessionError()
        with self._lock:
            self._prune_revoked(now)
            if session.session_id in self._revoked:
                raise InvalidSessionError()
        return session

    def revoke(self, token: str) -> None:
        try:
            session = self._decode(token)
        except InvalidSessionError:
            return
        now = self._clock()
        with self._lock:
            self._prune_revoked(now)
            if session.expires_at > now:
                self._revoked[session.session_id] = session.expires_at

    def _decode(self, token: str) -> AdminSession:
        if not token or not token.isascii():
            raise InvalidSessionError()
        payload_b64, sep, signature = token.partition(".")
        if not sep or not payload_b64 or not signature or "." in signature:
            raise InvalidSessionError()
        if not hmac.compare_digest(signature, self._sign(payload_b64)):
            raise InvalidSessionError()
        try:
            data = json.loads(_b64decode(payload_b64))
            aid, usr, exp, jti = data["aid"], data["usr"], data["exp"], data["jti"]
            if not (
                isinstance(aid, str)
                and isinstance(usr, str)
                and type(exp) is int
                and isinstance(jti, str)
                and jti
            ):
                raise InvalidSessionError()
            return AdminSession(UUID(aid), usr, jti, datetime.fromtimestamp(exp, UTC))
        except (KeyError, ValueError, TypeError, OverflowError, OSError) as error:
            raise InvalidSessionError() from error

    def _prune_revoked(self, now: datetime) -> None:
        for sid in [k for k, exp in self._revoked.items() if exp <= now]:
            del self._revoked[sid]
