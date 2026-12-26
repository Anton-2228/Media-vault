import threading
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI

from processing.consumer import JobConsumer
from processing.metrics import MetricsMiddleware, metrics


def create_app(
    consumer: JobConsumer,
    *,
    on_startup: Callable[[threading.Event], None] | None = None,
) -> FastAPI:
    """Сетевой слой сервиса — только `/metrics`: задания приходят из кафки."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        stopped = threading.Event()
        if on_startup is not None:
            on_startup(stopped)
        consumer.start()
        yield
        stopped.set()
        consumer.stop()

    app = FastAPI(title="Media Vault: processing", lifespan=lifespan)
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    return app
