from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from wrapper.api.errors import register_error_handlers
from wrapper.api.operations import router as operations_router
from wrapper.database.interface import Database
from wrapper.metrics import MetricsMiddleware, metrics


def create_app(database: Database) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        await database.close()

    app = FastAPI(title="Media Vault: wrapper", lifespan=lifespan)
    app.state.database = database
    app.add_middleware(MetricsMiddleware)
    app.include_router(operations_router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
