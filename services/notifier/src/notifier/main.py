import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from notifier.api.errors import register_error_handlers
from notifier.consumer import NotificationConsumer
from notifier.database.interface import NotifierDatabase
from notifier.delivery import NotificationDeliveryService, RetryPolicy
from notifier.metrics import MetricsMiddleware, metrics
from notifier.settings import Settings
from notifier.signals import SignalPublisher


def create_app(
    database: NotifierDatabase,
    signals: SignalPublisher,
    settings: Settings,
    *,
    consume_notifications: bool = False,
) -> FastAPI:
    """Собирает асинхронное приложение FastAPI сервиса-нотифайера.

    `consume_notifications` запускает фоновый консьюмер уведомлений из Kafka вместе с сервисом.
    Тесты HTTP-слоя и БД обходятся без него и без брокера.
    """
    retry_policy = RetryPolicy(initial_interval_seconds=settings.retry_initial_interval_seconds)
    delivery = NotificationDeliveryService(database, retry_policy)
    consumer = NotificationConsumer(
        delivery,
        signals,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group=settings.consumer_group,
        notifications_topic=settings.notifications_topic,
        max_message_bytes=settings.kafka_max_message_bytes,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if consume_notifications:
            consumer.start()
        yield
        # Консьюмер останавливается первым: его поток использует БД и отправитель сигналов Redis.
        if consume_notifications:
            await asyncio.to_thread(consumer.stop)
        await asyncio.to_thread(database.close)
        await asyncio.to_thread(signals.close)

    app = FastAPI(title="Media Vault: notifier", lifespan=lifespan)
    app.state.database = database
    app.state.delivery = delivery
    app.state.signals = signals
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
