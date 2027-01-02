import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from notifier.database.dto import NotificationState
from notifier.database.errors import DatabaseUnavailableError
from notifier.database.interface import NotifierDatabase

logger = logging.getLogger(__name__)

REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "Duration of HTTP requests. The _count series is the number of requests.",
    ["method", "endpoint", "status"],
)
NOTIFICATIONS_BY_STATE = Gauge(
    "notifier_notifications",
    "Number of notifications by delivery state.",
    ["state"],
)
NOTIFICATION_RETRIES = Counter(
    "notifier_notification_retries_total",
    "Retry delivery attempts of notifications (second and subsequent attempts).",
)
NOTIFICATIONS_UNDELIVERED = Counter(
    "notifier_notifications_undelivered_total",
    "Notifications moved to undelivered after the delivery deadline expired.",
)
OPEN_CONNECTIONS = Gauge(
    "notifier_open_connections",
    "Number of open WebSocket connections held by this notifier instance.",
)


class MetricsMiddleware:
    """Считает количество и длительность HTTP-запросов по шаблону маршрута и коду ответа."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        status = 500  # при необработанном исключении ответа нет, и код взять неоткуда

        async def send_and_remember_status(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        started = time.perf_counter()
        try:
            await self._app(scope, receive, send_and_remember_status)
        finally:
            # Шаблон маршрута, а не путь: с id в пути каждый запрос давал бы свою метку.
            route = scope.get("route")
            endpoint = route.path if route is not None else "unmatched"
            REQUEST_DURATION.labels(scope["method"], endpoint, str(status)).observe(
                time.perf_counter() - started
            )


def make_metrics_handler(
    database: NotifierDatabase, get_open_connections: Callable[[], int]
) -> Callable[[], Awaitable[Response]]:
    """Вернуть асинхронный обработчик `/metrics` с обновлением счетчиков из БД и реестра."""

    async def metrics() -> Response:
        OPEN_CONNECTIONS.set(get_open_connections())
        try:
            counts = await asyncio.to_thread(database.count_notifications_by_state)
        except DatabaseUnavailableError as error:
            logger.error("failed to refresh notification state metrics", exc_info=error)
        else:
            for state in NotificationState:
                NOTIFICATIONS_BY_STATE.labels(state.value).set(counts.get(state, 0))
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return metrics
