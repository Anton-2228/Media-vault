from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from wrapper.access_client import TransferReporter
from wrapper.api.errors import register_error_handlers
from wrapper.api.files import router as files_router
from wrapper.api.index import router as index_router
from wrapper.api.operations import router as operations_router
from wrapper.api.transfers import router as transfers_router
from wrapper.database.interface import Database
from wrapper.metrics import MetricsMiddleware, metrics
from wrapper.storage.interface import Storage


def create_app(database: Database, storage: Storage, reporter: TransferReporter) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        await database.close()
        await reporter.close()

    app = FastAPI(title="Media Vault: wrapper", lifespan=lifespan)
    app.state.database = database
    app.state.storage = storage
    app.state.reporter = reporter
    app.add_middleware(MetricsMiddleware)
    app.include_router(operations_router)
    app.include_router(index_router)
    app.include_router(files_router)
    app.include_router(transfers_router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
