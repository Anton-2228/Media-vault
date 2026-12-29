"""Ограничение попыток входа администратора по адресу отправителя.

По спецификации («МИКРОСЕРВИСЫ», пункт 12): не более 5 неудачных попыток в минуту с одного
адреса, после чего адрес блокируется на 15 минут. Шестая неудачная попытка за минуту включает
блокировку.
"""

import math
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field

_PRUNE_THRESHOLD = 1024


class LoginBlockedError(Exception):
    """Адрес временно заблокирован из-за превышения числа неудачных попыток входа."""

    def __init__(self, retry_after: int) -> None:
        super().__init__("too_many_login_attempts")
        self.retry_after = retry_after


class LoginRateLimiter(ABC):
    """Интерфейс ограничителя неудачных попыток входа администратора."""

    @abstractmethod
    def check(self, address: str) -> None: ...
    @abstractmethod
    def record_failure(self, address: str) -> None: ...
    @abstractmethod
    def record_success(self, address: str) -> None: ...


@dataclass(slots=True)
class _AddressState:
    failures: deque[float] = field(default_factory=deque)
    blocked_until: float | None = None


class InMemoryLoginRateLimiter(LoginRateLimiter):
    """Потокобезопасный ограничитель в памяти процесса со скользящим окном."""

    def __init__(
        self,
        *,
        max_failures: int = 5,
        window_seconds: float = 60.0,
        block_seconds: float = 900.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_failures < 1 or window_seconds <= 0 or block_seconds <= 0:
            raise ValueError("rate limiter thresholds must be positive")
        self._max_failures = max_failures
        self._window_seconds = window_seconds
        self._block_seconds = block_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._states: dict[str, _AddressState] = {}

    def check(self, address: str) -> None:
        now = self._clock()
        with self._lock:
            state = self._states.get(address)
            if state is None or state.blocked_until is None:
                return
            if now < state.blocked_until:
                raise LoginBlockedError(max(1, math.ceil(state.blocked_until - now)))
            state.blocked_until = None
            state.failures.clear()

    def record_failure(self, address: str) -> None:
        now = self._clock()
        with self._lock:
            if len(self._states) >= _PRUNE_THRESHOLD:
                self._prune_stale(now)
            state = self._states.setdefault(address, _AddressState())
            if state.blocked_until is not None:
                if now < state.blocked_until:
                    raise LoginBlockedError(max(1, math.ceil(state.blocked_until - now)))
                state.blocked_until = None
                state.failures.clear()
            self._prune_failures(state, now)
            state.failures.append(now)
            if len(state.failures) > self._max_failures:
                state.blocked_until = now + self._block_seconds
                state.failures.clear()
                raise LoginBlockedError(max(1, math.ceil(self._block_seconds)))

    def record_success(self, address: str) -> None:
        with self._lock:
            self._states.pop(address, None)

    def _prune_failures(self, state: _AddressState, now: float) -> None:
        cutoff = now - self._window_seconds
        while state.failures and state.failures[0] <= cutoff:
            state.failures.popleft()

    def _prune_stale(self, now: float) -> None:
        for address in list(self._states):
            state = self._states[address]
            if state.blocked_until is not None and now >= state.blocked_until:
                state.blocked_until = None
            self._prune_failures(state, now)
            if state.blocked_until is None and not state.failures:
                del self._states[address]
