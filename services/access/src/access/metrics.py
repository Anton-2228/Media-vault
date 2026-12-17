import time

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "Duration of HTTP requests. The _count series is the number of requests.",
    ["method", "endpoint", "status"],
)
TOKENS_BAD_SIGNATURE = Counter(
    "one_time_tokens_bad_signature",
    "One-time tokens rejected by signature, without a request to the knowledge base.",
)
METADATA_DIVERGENCES = Counter(
    "metadata_index_divergences",
    "Files whose metadata json is missing or does not match the index entry after a re-read.",
)
# Метрики периодических задач живут в процессе воркера Celery и отдаются его сервером метрик.
# shortcut: значения Gauge задает воркер, выполнивший последнюю задачу; при нескольких воркерах
# у остальных они устаревают, поэтому в запросах брать max. Пересмотреть на шаге 7.3.
OPERATIONS_PICKED_UP = Counter(
    "operations_picked_up",
    "Operations the periodic task acted on because no job or transfer result came.",
    ["state"],
)
JOBS_RESENT = Counter("jobs_resent", "Jobs sent to the processing service again.", ["state"])
JOBS_STUCK = Gauge(
    "jobs_stuck", "Operations in processing or rolling_back without a result longer than expected."
)
OPERATIONS_ROLLING_BACK = Gauge("operations_rolling_back", "Operations in rolling_back.")
OPERATIONS_STUCK_IN_ROLLBACK = Counter(
    "operations_stuck_in_rollback",
    "Operations moved to needs_intervention after the last allowed failed rollback attempt.",
)
TRASH_UNCLEANED = Gauge(
    "trash_uncleaned",
    "Completed operations whose trash cleaning is not confirmed for longer than expected.",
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
            # Шаблон маршрута, а не путь: с id в пути каждая операция давала бы свою метку.
            route = scope.get("route")
            endpoint = route.path if route is not None else "unmatched"
            REQUEST_DURATION.labels(scope["method"], endpoint, str(status)).observe(
                time.perf_counter() - started
            )


def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
