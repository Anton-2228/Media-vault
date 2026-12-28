from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from auth.api.admin import router as admin_router
from auth.api.applications import router as applications_router
from auth.api.errors import register_error_handlers
from auth.applications import ApplicationsService
from auth.clients import ClientsService
from auth.database.interface import AuthDatabase
from auth.metrics import MetricsMiddleware, metrics
from auth.security import ScryptSecretHasher, SecretHasher


def create_app(database: AuthDatabase, hasher: SecretHasher | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        database.close()

    secret_hasher = hasher or ScryptSecretHasher()
    app = FastAPI(title="Media Vault: auth", lifespan=lifespan)
    app.state.database = database
    app.state.applications = ApplicationsService(database, secret_hasher)
    app.state.clients = ClientsService(database)
    app.add_middleware(MetricsMiddleware)
    app.include_router(applications_router)
    app.include_router(admin_router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
