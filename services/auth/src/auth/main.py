from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from auth.api.applications import router as applications_router
from auth.api.errors import register_error_handlers
from auth.applications import ApplicationsService
from auth.database.interface import AuthDatabase
from auth.metrics import MetricsMiddleware, metrics


def create_app(database: AuthDatabase) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        database.close()

    app = FastAPI(title="Media Vault: auth", lifespan=lifespan)
    app.state.database = database
    app.state.applications = ApplicationsService(database)
    app.add_middleware(MetricsMiddleware)
    app.include_router(applications_router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
