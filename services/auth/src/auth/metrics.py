import logging
import time
from collections.abc import Callable

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from auth.database.dto import ApplicationState, OutboxState
from auth.database.errors import DatabaseUnavailableError
from auth.database.interface import AuthDatabase

logger = logging.getLogger(__name__)

REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "Duration of HTTP requests. The _count series is the number of requests.",
    ["method", "endpoint", "status"],
)
TOKENS_ISSUED = Counter(
    "auth_tokens_issued_total",
    "Bearer tokens issued to registered client services.",
)
TOKEN_ISSUE_FAILURES = Counter(
    "auth_token_issue_failures_total",
    "Failed attempts to obtain a bearer token, by reason.",
    ["reason"],
)
TOKEN_VERIFY_FAILURES = Counter(
    "auth_token_verify_failures_total",
    "Failed bearer token verifications, by reason.",
    ["reason"],
)
APPLICATIONS_BY_STATE = Gauge(
    "auth_applications",
    "Number of registration applications by state.",
    ["state"],
)
OUTBOX_ORDERS_BY_STATE = Gauge(
    "auth_outbox_orders",
    "Number of outbox orders by delivery state.",
    ["state"],
)
OUTBOX_OLDEST_PENDING_AGE = Gauge(
    "auth_outbox_oldest_pending_age_seconds",
    "Age in seconds of the oldest pending outbox order (0 when none).",
)
OUTBOX_OVERDUE_TOTAL = Counter(
    "auth_outbox_overdue_total",
    "Failed delivery attempts for outbox orders pending longer than the configured threshold.",
    ["target", "action"],
)


class MetricsMiddleware:
    """Считает количество и длительность запросов по шаблону маршрута и коду ответа."""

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


def make_metrics_handler(database: AuthDatabase) -> Callable[[], Response]:
    """Вернуть обработчик `/metrics`, обновляющий счетчики заявок и поручений из БД."""

    def metrics() -> Response:
        try:
            app_counts = database.count_applications_by_state()
            outbox_stats = database.get_outbox_metrics()
        except DatabaseUnavailableError as error:
            logger.error("failed to refresh database state metrics", exc_info=error)
        else:
            for state in ApplicationState:
                APPLICATIONS_BY_STATE.labels(state.value).set(app_counts.get(state, 0))
            for outbox_state in OutboxState:
                OUTBOX_ORDERS_BY_STATE.labels(outbox_state.value).set(
                    outbox_stats.counts_by_state.get(outbox_state, 0)
                )
            OUTBOX_OLDEST_PENDING_AGE.set(outbox_stats.oldest_pending_age_seconds)
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return metrics
