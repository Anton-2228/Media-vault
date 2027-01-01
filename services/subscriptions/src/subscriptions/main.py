from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from subscriptions.api.errors import register_error_handlers
from subscriptions.api.routes import router as subscriptions_router
from subscriptions.database.interface import SubscriptionsDatabase
from subscriptions.matching import EventMatcher
from subscriptions.metrics import MetricsMiddleware, metrics
from subscriptions.service import SubscriptionsService


def create_app(database: SubscriptionsDatabase) -> FastAPI:
    """Собирает приложение FastAPI сервиса подписок."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        database.close()

    app = FastAPI(title="Media Vault: subscriptions", lifespan=lifespan)
    app.state.database = database
    app.state.service = SubscriptionsService(database)
    app.state.matcher = EventMatcher(database)
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    app.include_router(subscriptions_router)
    register_error_handlers(app)
    return app
