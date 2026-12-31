from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from subscriptions.api.errors import register_error_handlers
from subscriptions.database.interface import SubscriptionsDatabase
from subscriptions.metrics import MetricsMiddleware, metrics


def create_app(database: SubscriptionsDatabase) -> FastAPI:
    """Собирает приложение FastAPI сервиса подписок."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        database.close()

    app = FastAPI(title="Media Vault: subscriptions", lifespan=lifespan)
    app.state.database = database
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
