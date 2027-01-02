import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from notifier.api.errors import register_error_handlers
from notifier.api.internal import internal_router
from notifier.api.websocket import router as websocket_router
from notifier.connections import ConnectionHub
from notifier.consumer import NotificationConsumer
from notifier.database.interface import NotifierDatabase
from notifier.delivery import NotificationDeliveryService, RetryPolicy
from notifier.metrics import MetricsMiddleware, make_metrics_handler
from notifier.orders import AuthOrderService
from notifier.settings import Settings
from notifier.signals import RedisSignalSubscriber, SignalPublisher, SignalSubscriber


def create_app(
    database: NotifierDatabase,
    signals: SignalPublisher,
    settings: Settings,
    *,
    subscriber: SignalSubscriber | None = None,
    consume_notifications: bool = False,
    subscribe_signals: bool = False,
) -> FastAPI:
    """Собирает асинхронное приложение FastAPI сервиса-нотифайера.

    `consume_notifications` запускает фоновый консьюмер уведомлений из Kafka, а
    `subscribe_signals` — подписку на каналы Redis pub/sub (соединения принимаются только
    при активной подписке). Модульные тесты без брокеров оставляют оба флага выключенными.
    """
    retry_policy = RetryPolicy(initial_interval_seconds=settings.retry_initial_interval_seconds)
    delivery = NotificationDeliveryService(database, retry_policy)
    orders = AuthOrderService(database, signals)
    active_subscriber = subscriber
    if active_subscriber is None and subscribe_signals:
        active_subscriber = RedisSignalSubscriber(
            settings.redis_url,
            timeout=settings.redis_timeout,
            health_check_interval=settings.redis_health_check_interval,
            reconnect_delay=settings.redis_reconnect_delay,
        )
    hub = ConnectionHub(
        delivery,
        max_connections_per_client=settings.max_connections_per_client,
        accepting=active_subscriber is None,
    )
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
        if active_subscriber is not None:
            active_subscriber.start(hub)
        if consume_notifications:
            consumer.start()
        yield
        # Останавливаем источники событий до закрытия соединений, БД и отправителя Redis.
        if consume_notifications:
            await asyncio.to_thread(consumer.stop)
        if active_subscriber is not None:
            await active_subscriber.stop()
        await hub.shutdown()
        await asyncio.to_thread(database.close)
        await asyncio.to_thread(signals.close)

    app = FastAPI(title="Media Vault: notifier", lifespan=lifespan)
    app.state.database = database
    app.state.delivery = delivery
    app.state.orders = orders
    app.state.signals = signals
    app.state.hub = hub
    app.state.settings = settings
    app.add_middleware(MetricsMiddleware)
    app.add_api_route(
        "/metrics",
        make_metrics_handler(database, lambda: hub.open_connections_count),
        include_in_schema=False,
    )
    app.include_router(websocket_router)
    app.include_router(internal_router)
    register_error_handlers(app)
    return app
