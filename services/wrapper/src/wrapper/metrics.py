import time

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "Duration of HTTP requests. The _count series is the number of requests.",
    ["method", "endpoint", "status"],
)
# Передачи файлов: `action` — upload (скачивание добавит шаг 3.2), `result` — completed или
# aborted. Оборванные передачи — ряд с result="aborted".
TRANSFERS = Counter("file_transfers_total", "File transfers by result.", ["action", "result"])
TRANSFER_BYTES = Counter(
    "file_transfer_bytes_total", "Bytes received or sent in file transfers.", ["action"]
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
