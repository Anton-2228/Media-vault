from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from auth.admins import AdminsService
from auth.api.admin import router as admin_router
from auth.api.applications import router as applications_router
from auth.api.clients import router as clients_router
from auth.api.errors import register_error_handlers
from auth.api.tokens import router as tokens_router
from auth.applications import ApplicationsService
from auth.clients import ClientsService
from auth.database.interface import AuthDatabase
from auth.metrics import MetricsMiddleware, make_metrics_handler
from auth.outbox import OutboxDispatcher
from auth.security import ScryptSecretHasher, SecretHasher
from auth.tokens import HmacTokenSigner, TokenSigner, TokensService


def create_app(
    database: AuthDatabase,
    *,
    token_key: bytes | None = None,
    token_ttl: int = 3600,
    recovery_mode: bool = False,
    hasher: SecretHasher | None = None,
    signer: TokenSigner | None = None,
    outbox_dispatcher: OutboxDispatcher | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        if outbox_dispatcher is not None:
            outbox_dispatcher.close()
        database.close()

    if signer is None:
        if token_key is None:
            raise ValueError("token_key or signer must be provided")
        token_signer: TokenSigner = HmacTokenSigner(token_key, ttl_seconds=token_ttl)
    else:
        token_signer = signer

    secret_hasher = hasher or ScryptSecretHasher()
    app = FastAPI(title="Media Vault: auth", lifespan=lifespan)
    app.state.database = database
    app.state.applications = ApplicationsService(database, secret_hasher)
    app.state.clients = ClientsService(database, secret_hasher, outbox_dispatcher=outbox_dispatcher)
    app.state.admins = AdminsService(database, secret_hasher)
    app.state.tokens = TokensService(
        database, secret_hasher, token_signer, recovery_mode=recovery_mode
    )
    app.add_middleware(MetricsMiddleware)
    app.include_router(applications_router)
    app.include_router(clients_router)
    app.include_router(admin_router)
    app.include_router(tokens_router)
    app.add_api_route("/metrics", make_metrics_handler(database), include_in_schema=False)
    register_error_handlers(app)
    return app
