from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from subscriptions.api.errors import register_error_handlers
from subscriptions.api.routes import internal_router
from subscriptions.api.routes import router as subscriptions_router
from subscriptions.database.interface import SubscriptionsDatabase
from subscriptions.events import EventConsumer
from subscriptions.kafka import Producer
from subscriptions.matching import EventMatcher
from subscriptions.metrics import MetricsMiddleware, metrics
from subscriptions.service import RevocationService, SubscriptionsService
from subscriptions.settings import Settings


def create_app(
    database: SubscriptionsDatabase,
    producer: Producer,
    settings: Settings,
    *,
    consume_events: bool = False,
) -> FastAPI:
    """Собирает приложение FastAPI сервиса подписок.

    `consume_events` запускает фоновый консьюмер событий из кафки вместе с сервисом. Тесты
    эндпоинтов обходятся без него и без брокера.
    """
    matcher = EventMatcher(database)
    consumer = EventConsumer(
        matcher,
        producer,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group=settings.consumer_group,
        events_topic=settings.events_topic,
        notifications_topic=settings.notifications_topic,
        max_message_bytes=settings.kafka_max_message_bytes,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if consume_events:
            consumer.start()
        yield
        # Консьюмер останавливается первым: его обработчик использует БД и продьюсер.
        if consume_events:
            consumer.stop()
        database.close()
        producer.close()

    app = FastAPI(title="Media Vault: subscriptions", lifespan=lifespan)
    app.state.database = database
    app.state.service = SubscriptionsService(database)
    app.state.matcher = matcher
    app.state.revocation = RevocationService(
        database, producer, notifications_topic=settings.notifications_topic
    )
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    app.include_router(subscriptions_router)
    app.include_router(internal_router)
    register_error_handlers(app)
    return app
