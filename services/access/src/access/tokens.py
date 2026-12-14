"""Одноразовые токены: случайная часть и подпись HMAC-SHA-256 этой части.

Подпись не заменяет проверку в базе знаний, а только отсекает строки, которые сервис доступа
не выдавал: такие он отклоняет по подписи, не обращаясь к сервису-обертке (раздел «ОПЕРАЦИИ»
спецификации, «Подпись одноразового токена»).
"""

import base64
import hashlib
import hmac
import secrets

# 256 бит случайности: токен нельзя подобрать.
_RANDOM_BYTES = 32


def _encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class TokenSigner:
    """Составляет токен вида `<случайная часть>.<подпись>`, обе части в base64url."""

    def __init__(self, key: bytes) -> None:
        self._key = key

    def _sign(self, random_part: str) -> str:
        return _encode(hmac.digest(self._key, random_part.encode(), hashlib.sha256))

    def issue(self) -> str:
        random_part = _encode(secrets.token_bytes(_RANDOM_BYTES))
        return f"{random_part}.{self._sign(random_part)}"

    def verify(self, token: str) -> bool:
        """Подписан ли токен этим ключом. Выдан ли он и не израсходован ли, решает обертка."""
        random_part, _, signature = token.partition(".")
        # compare_digest принимает только ASCII-строки; время сравнения не зависит от совпадения.
        return signature.isascii() and hmac.compare_digest(signature, self._sign(random_part))
