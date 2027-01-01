import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from notifier.api.errors import register_error_handlers
from notifier.database.interface import NotifierDatabase
from notifier.metrics import MetricsMiddleware, metrics


def create_app(database: NotifierDatabase) -> FastAPI:
    """Собирает асинхронное приложение FastAPI сервиса-нотифайера."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        await asyncio.to_thread(database.close)

    app = FastAPI(title="Media Vault: notifier", lifespan=lifespan)
    app.state.database = database
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
