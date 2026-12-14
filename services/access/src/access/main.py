from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

from fastapi import FastAPI

from access.api.errors import register_error_handlers
from access.api.operations import router as operations_router
from access.api.transfers import router as transfers_router
from access.kafka import Producer
from access.metrics import MetricsMiddleware, metrics
from access.operations import OperationsService
from access.policy import AccessPolicy
from access.settings import Settings
from access.tokens import TokenSigner
from access.transfers import TransfersService
from access.wrapper_client import WrapperClient


def create_app(
    wrapper: WrapperClient,
    signer: TokenSigner,
    policy: AccessPolicy,
    producer: Producer,
    settings: Settings,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        wrapper.close()
        producer.close()

    app = FastAPI(title="Media Vault: access", lifespan=lifespan)
    app.state.settings = settings
    app.state.service = OperationsService(
        wrapper,
        signer,
        policy,
        issued_id_ttl=timedelta(seconds=settings.issued_id_ttl),
        upload_token_ttl=timedelta(seconds=settings.upload_token_ttl),
        max_file_size=settings.max_file_size,
    )
    app.state.transfers = TransfersService(
        wrapper,
        signer,
        producer,
        jobs_topic=settings.jobs_topic,
        max_file_size=settings.max_file_size,
        max_transfer_duration=timedelta(seconds=settings.max_transfer_duration),
    )
    app.add_middleware(MetricsMiddleware)
    app.include_router(operations_router)
    app.include_router(transfers_router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
