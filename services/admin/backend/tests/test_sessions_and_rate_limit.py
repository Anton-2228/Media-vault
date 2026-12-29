from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from admin.auth_client import AdminIdentity
from admin.rate_limit import InMemoryLoginRateLimiter, LoginBlockedError
from admin.sessions import HmacSessionManager, InvalidSessionError

KEY = b"0123456789abcdef0123456789abcdef"


def test_session_create_verify_and_expire():
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    manager = HmacSessionManager(KEY, ttl_seconds=60, clock=lambda: now)
    admin = AdminIdentity(admin_id=uuid4(), username="admin")

    token, created = manager.create(admin)
    verified = manager.verify(token)

    assert verified == created
    assert verified.admin_id == admin.admin_id
    assert verified.username == "admin"

    now = now + timedelta(seconds=60)
    with pytest.raises(InvalidSessionError):
        manager.verify(token)


def test_session_rejects_tampered_wrong_key_and_revoked():
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    manager = HmacSessionManager(KEY, ttl_seconds=300, clock=lambda: now)
    other = HmacSessionManager(
        b"fedcba9876543210fedcba9876543210", ttl_seconds=300, clock=lambda: now
    )
    admin = AdminIdentity(admin_id=uuid4(), username="admin")

    token, _ = manager.create(admin)
    payload, sig = token.split(".")
    tampered = f"{payload}.{'A' if sig[0] != 'A' else 'B'}{sig[1:]}"

    for bad in ("", "no-dot", "a.b.c", "не-ascii.sig", tampered):
        with pytest.raises(InvalidSessionError):
            manager.verify(bad)

    with pytest.raises(InvalidSessionError):
        other.verify(token)

    manager.revoke(token)
    with pytest.raises(InvalidSessionError):
        manager.verify(token)

    # Повторный отзыв и отзыв мусорной строки безопасны.
    manager.revoke("invalid-token")
    manager.revoke(token)


def test_session_manager_validates_init_args():
    with pytest.raises(ValueError):
        HmacSessionManager(b"too-short")
    with pytest.raises(ValueError):
        HmacSessionManager(KEY, ttl_seconds=0)


def test_rate_limiter_blocks_on_sixth_failure_for_15_minutes():
    now = 1000.0
    limiter = InMemoryLoginRateLimiter(
        max_failures=5, window_seconds=60.0, block_seconds=900.0, clock=lambda: now
    )

    for step in range(5):
        now += 1.0
        limiter.check("10.0.0.1")
        limiter.record_failure("10.0.0.1")
        assert step < 5

    # Шестая неудачная попытка за минуту блокирует адрес на 15 минут.
    now += 1.0
    with pytest.raises(LoginBlockedError) as exc:
        limiter.record_failure("10.0.0.1")
    assert exc.value.retry_after == 900

    # Повторная проверка в течение 15 минут отклоняется с оставшимся временем.
    now += 100.0
    with pytest.raises(LoginBlockedError) as check_exc:
        limiter.check("10.0.0.1")
    assert check_exc.value.retry_after == 800

    # Другой адрес не затронут.
    limiter.check("10.0.0.2")

    # Через 15 минут блокировка снимается.
    now += 800.0
    limiter.check("10.0.0.1")


def test_rate_limiter_sliding_window_and_success_reset():
    now = 100.0
    limiter = InMemoryLoginRateLimiter(
        max_failures=5, window_seconds=60.0, block_seconds=900.0, clock=lambda: now
    )

    for _ in range(5):
        limiter.record_failure("10.0.0.1")

    # Спустя минуту старые ошибки выпали из окна: шестая не блокирует.
    now += 61.0
    limiter.record_failure("10.0.0.1")

    # Успешный вход сбрасывает счетчик.
    for _ in range(4):
        limiter.record_failure("10.0.0.1")
    limiter.record_success("10.0.0.1")
    for _ in range(5):
        limiter.record_failure("10.0.0.1")
