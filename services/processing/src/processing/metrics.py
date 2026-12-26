import time

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "Duration of HTTP requests. The _count series is the number of requests.",
    ["method", "endpoint", "status"],
)
JOB_DURATION = Histogram(
    "processing_job_duration_seconds",
    "Duration of jobs by kind and outcome. The _count series is the number of jobs.",
    ["job", "outcome"],
    buckets=(0.1, 0.5, 1, 5, 15, 60, 300, 900, 1800, 3600),
)
LOST_FILES = Counter(
    "processing_lost_files",
    "Moves where neither the source nor the target path holds the file: the data is lost.",
)
CONSUMER_LAG = Gauge(
    "kafka_consumer_lag",
    "Messages of the jobs topic not yet committed by this instance, by partition.",
    ["topic", "partition"],
)
INDEX_SCAN_IN_PROGRESS = Gauge(
    "processing_index_scan_in_progress",
    "Whether an index rebuild scan is currently running (1) or not (0).",
)
INDEX_SCAN_FILES_TOTAL = Gauge(
    "processing_index_scan_files_total",
    "Total number of metadata json files found for the current or last index scan.",
)
INDEX_SCAN_FILES_PROCESSED = Gauge(
    "processing_index_scan_files_processed",
    "Number of metadata json files processed in the current or last index scan.",
)
INDEX_SCAN_FILES_INDEXED = Counter(
    "processing_index_scan_files_indexed",
    "Metadata json files indexed during scans.",
)
INDEX_SCAN_FILES_SKIPPED = Counter(
    "processing_index_scan_files_skipped",
    "Metadata json files skipped during scans due to errors or conflicts.",
    ["reason"],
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
