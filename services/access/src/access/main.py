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
from access.owner import OwnerActions
from access.policy import AccessPolicy
from access.queries import ReadQueries
from access.results import ResultConsumer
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
    *,
    consume_results: bool = False,
) -> FastAPI:
    """`consume_results` запускает консьюмер результатов заданий вместе с сервисом. Тесты
    эндпоинтов обходятся без него и без кафки."""
    owner = OwnerActions.from_settings(wrapper, producer, settings)
    consumer = ResultConsumer(
        wrapper,
        owner,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group=settings.consumer_group,
        topic=settings.results_topic,
        max_message_bytes=settings.kafka_max_message_bytes,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if consume_results:
            consumer.start()
        yield
        # Консьюмер останавливается первым: его действие еще может идти через клиентов.
        if consume_results:
            consumer.stop()
        wrapper.close()
        producer.close()

    app = FastAPI(title="Media Vault: access", lifespan=lifespan)
    app.state.settings = settings
    app.state.service = OperationsService(
        wrapper,
        signer,
        policy,
        owner,
        issued_id_ttl=timedelta(seconds=settings.issued_id_ttl),
        upload_token_ttl=timedelta(seconds=settings.upload_token_ttl),
        instant_deadline=timedelta(seconds=settings.instant_deadline),
        max_file_size=settings.max_file_size,
    )
    app.state.queries = ReadQueries(
        wrapper,
        signer,
        policy,
        deadline=timedelta(seconds=settings.query_deadline),
        download_token_ttl=timedelta(seconds=settings.download_token_ttl),
        max_page_size=settings.max_page_size,
    )
    app.state.transfers = TransfersService(
        wrapper,
        signer,
        owner,
        max_file_size=settings.max_file_size,
        max_transfer_duration=timedelta(seconds=settings.max_transfer_duration),
        max_transfers=settings.max_transfers,
    )
    app.add_middleware(MetricsMiddleware)
    app.include_router(operations_router)
    app.include_router(transfers_router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
