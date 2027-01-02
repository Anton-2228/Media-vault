"""Тесты задач Celery, недельного срока доставки, метрик и приема поручений auth."""

import asyncio
import json
import logging
import socket
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta

import httpx2 as httpx
import pytest
import uvicorn
import websockets
from conftest import POSTGRES_IMAGE, RecordingSignalPublisher, make_settings, migrate
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import NullPool, create_engine, update
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy
from websockets.exceptions import ConnectionClosed

from notifier.database.dto import NotificationState
from notifier.database.models import NotificationModel
from notifier.database.postgres import PostgresNotifierDatabase
from notifier.logs import JsonFormatter
from notifier.main import create_app
from notifier.metrics import (
    NOTIFICATION_RETRIES,
    NOTIFICATIONS_UNDELIVERED,
)
from notifier.settings import CelerySettings, WorkerSettings
from notifier.signals import RedisSignalPublisher, SignalPublisher, SignalPublishError
from notifier.tasks import create_celery, register_tasks

REDIS_IMAGE = "redis:8.4-alpine"


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _ws_headers(client_id: uuid.UUID, *, ttl_seconds: float = 3600.0) -> dict[str, str]:
    expires = (
        (datetime.now(UTC) + timedelta(seconds=ttl_seconds)).isoformat().replace("+00:00", "Z")
    )
    return {"X-Client-Id": str(client_id), "X-Client-Token-Expires-At": expires}


def _wait_until(condition: Callable[[], bool], timeout: float = 10.0) -> None:
    started = time.monotonic()
    while not condition():
        assert time.monotonic() - started < timeout, "condition not reached"
        time.sleep(0.05)


class _RunningServer:
    def __init__(self, app: FastAPI) -> None:
        self.app = app
        self.port = _free_port()
        config = uvicorn.Config(
            app, host="127.0.0.1", port=self.port, log_config=None, access_log=False
        )
        self._server = uvicorn.Server(config)
        self._server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    @property
    def http_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def ws_url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/ws/notifications"

    def __enter__(self) -> _RunningServer:
        self._thread.start()
        _wait_until(lambda: self._server.started, timeout=10.0)
        return self

    def __exit__(self, *_: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10.0)


@pytest.fixture(scope="module")
def redis_url() -> Iterator[str]:
    container = (
        DockerContainer(REDIS_IMAGE)
        .with_exposed_ports(6379)
        .waiting_for(LogMessageWaitStrategy("Ready to accept connections").with_startup_timeout(30))
    )
    with container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/2"


def _set_timestamps(
    database_url: str,
    notification_id: uuid.UUID,
    *,
    received_at: datetime | None = None,
    next_attempt_at: datetime | None = None,
) -> None:
    values: dict[str, object] = {}
    if received_at is not None:
        values["received_at"] = received_at
    if next_attempt_at is not None:
        values["next_attempt_at"] = next_attempt_at
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as conn:
            conn.execute(
                update(NotificationModel)
                .where(NotificationModel.id == notification_id)
                .values(**values)
            )
    finally:
        engine.dispose()


def _make_worker_settings(database_url: str, **overrides: object) -> WorkerSettings:
    defaults: dict[str, object] = {
        "database_url": database_url,
        "redis_url": "redis://localhost:6379/2",
        "signal_batch_size": 100,
        "expire_batch_size": 100,
        "max_delivery_duration_seconds": 7 * 24 * 3600,
    }
    defaults.update(overrides)
    return WorkerSettings.model_validate(defaults)


def test_celery_configuration_uses_own_queue_acks_late_and_schedule():
    settings = CelerySettings(
        redis_url="redis://redis:6379/2",
        signal_check_interval=12.0,
        expire_check_interval=120.0,
    )
    app = create_celery(settings)

    assert app.conf.task_default_queue == "notifier"
    assert app.conf.task_acks_late is True
    assert app.conf.task_ignore_result is True
    assert app.conf.broker_connection_retry_on_startup is True
    assert app.conf.worker_pool == "threads"
    schedule = {entry["task"]: entry["schedule"] for entry in app.conf.beat_schedule.values()}
    assert schedule == {
        "notifier.signal_due_notifications": 12.0,
        "notifier.expire_old_notifications": 120.0,
    }


def test_signal_due_notifications_batches_all_due_subscribers_and_isolates_errors(
    database_url: str,
    clean_database: PostgresNotifierDatabase,
    caplog: pytest.LogCaptureFixture,
):
    due_clients = sorted(uuid.uuid4() for _ in range(5))
    future_client = uuid.uuid4()
    delivered_client = uuid.uuid4()
    failing_client = due_clients[2]

    # У первого клиента два уведомления — сигнал ему должен прийти один раз за запуск.
    for _ in range(2):
        clean_database.create_notification(
            notification_id=uuid.uuid4(),
            subscriber_id=due_clients[0],
            notification_type="file_change",
            payload={"k": 1},
        )
    for cid in due_clients[1:]:
        clean_database.create_notification(
            notification_id=uuid.uuid4(),
            subscriber_id=cid,
            notification_type="file_change",
            payload={"k": 2},
        )

    future_note = clean_database.create_notification(
        notification_id=uuid.uuid4(),
        subscriber_id=future_client,
        notification_type="file_change",
        payload={"k": 3},
    )
    _set_timestamps(
        database_url, future_note.id, next_attempt_at=datetime.now(UTC) + timedelta(minutes=10)
    )

    delivered_note = clean_database.create_notification(
        notification_id=uuid.uuid4(),
        subscriber_id=delivered_client,
        notification_type="file_change",
        payload={"k": 4},
    )
    assert (
        clean_database.acknowledge_notification(delivered_note.id, subscriber_id=delivered_client)
        is not None
    )

    class FlakySignals(SignalPublisher):
        def __init__(self) -> None:
            self.sent: list[uuid.UUID] = []

        def publish_notifications_ready(self, subscriber_id: uuid.UUID) -> None:
            if subscriber_id == failing_client:
                raise SignalPublishError("transient redis error")
            self.sent.append(subscriber_id)

        def publish_close_connections(self, subscriber_id: uuid.UUID) -> None:
            return None

        def close(self) -> None:
            return None

    signals = FlakySignals()
    settings = _make_worker_settings(database_url, signal_batch_size=2)
    celery_app = create_celery(settings)
    register_tasks(celery_app, settings, clean_database, signals)

    with caplog.at_level(logging.WARNING, logger="notifier.tasks"):
        signaled_count = celery_app.tasks["notifier.signal_due_notifications"].apply().get()

    assert signaled_count == 4
    expected_sent = [cid for cid in due_clients if cid != failing_client]
    assert signals.sent == expected_sent
    assert future_client not in signals.sent
    assert delivered_client not in signals.sent

    entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
    assert any(
        entry["level"] == "WARNING" and entry.get("client_id") == str(failing_client)
        for entry in entries
    )


def test_lost_signal_is_recovered_by_periodic_celery_task(
    database_url: str,
    clean_database: PostgresNotifierDatabase,
    redis_url: str,
):
    """Потерянный сигнал не теряет уведомление: его рассылает периодическая задача Celery."""
    client_id = uuid.uuid4()
    notification_id = uuid.uuid4()

    db = PostgresNotifierDatabase(database_url)
    pub = RedisSignalPublisher(redis_url)
    app = create_app(
        db, pub, make_settings(database_url, redis_url=redis_url), subscribe_signals=True
    )

    async def scenario() -> None:
        with _RunningServer(app) as server:
            _wait_until(lambda: app.state.hub.is_accepting)
            async with websockets.connect(
                server.ws_url, additional_headers=_ws_headers(client_id)
            ) as ws:
                _wait_until(lambda: app.state.hub.has_connections(client_id))

                # Сохраняем уведомление в БД напрямую без отправки сигнала в Redis (потеря сигнала).
                clean_database.create_notification(
                    notification_id=notification_id,
                    subscriber_id=client_id,
                    notification_type="file_change",
                    payload={"change_type": "added", "operation_id": str(uuid.uuid4())},
                )

                # Периодическая задача Celery рассылает сигнал — клиент получает уведомление.
                worker_settings = _make_worker_settings(database_url, redis_url=redis_url)
                celery_app = create_celery(worker_settings)
                worker_signals = RedisSignalPublisher(redis_url)
                try:
                    register_tasks(celery_app, worker_settings, clean_database, worker_signals)
                    signaled = await asyncio.to_thread(
                        lambda: celery_app.tasks["notifier.signal_due_notifications"].apply().get()
                    )
                    assert signaled == 1
                finally:
                    worker_signals.close()

                frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=5.0))
                assert frame["notification_id"] == str(notification_id)
                await ws.send(json.dumps({"notification_id": str(notification_id)}))
                _wait_until(
                    lambda: (
                        clean_database.get_notification(notification_id).state
                        == NotificationState.DELIVERED
                    )
                )

    asyncio.run(scenario())


def test_expire_old_notifications_marks_week_old_undelivered_logs_error_and_counts_metric(
    database_url: str,
    clean_database: PostgresNotifierDatabase,
    caplog: pytest.LogCaptureFixture,
):
    """Уведомление старше недели переводится в `undelivered`, пишется ERROR, запись остается."""
    now = datetime.now(UTC)
    client_id = uuid.uuid4()
    op_id = uuid.uuid4()

    expired_ids: list[uuid.UUID] = []
    for idx in range(5):
        nid = uuid.uuid4()
        payload: dict[str, object] = {"seq": idx}
        if idx == 0:
            payload["operation_id"] = str(op_id)
        clean_database.create_notification(
            notification_id=nid,
            subscriber_id=client_id,
            notification_type="file_change",
            payload=payload,
        )
        _set_timestamps(database_url, nid, received_at=now - timedelta(days=7, minutes=idx + 1))
        expired_ids.append(nid)

    fresh_id = uuid.uuid4()
    clean_database.create_notification(
        notification_id=fresh_id,
        subscriber_id=client_id,
        notification_type="file_change",
        payload={"seq": "fresh"},
    )
    _set_timestamps(database_url, fresh_id, received_at=now - timedelta(days=6, hours=23))

    delivered_old_id = uuid.uuid4()
    clean_database.create_notification(
        notification_id=delivered_old_id,
        subscriber_id=client_id,
        notification_type="file_change",
        payload={"seq": "delivered"},
    )
    assert (
        clean_database.acknowledge_notification(delivered_old_id, subscriber_id=client_id)
        is not None
    )
    _set_timestamps(database_url, delivered_old_id, received_at=now - timedelta(days=10))

    settings = _make_worker_settings(
        database_url, expire_batch_size=2, max_delivery_duration_seconds=7 * 24 * 3600
    )
    celery_app = create_celery(settings)
    register_tasks(celery_app, settings, clean_database, RecordingSignalPublisher())

    before_counter = NOTIFICATIONS_UNDELIVERED._value.get()
    with caplog.at_level(logging.ERROR, logger="notifier.tasks"):
        expired_count = celery_app.tasks["notifier.expire_old_notifications"].apply().get()
        # Повторный запуск идемпотентен: больше ничего не переводит.
        second_count = celery_app.tasks["notifier.expire_old_notifications"].apply().get()

    assert expired_count == 5
    assert second_count == 0
    assert NOTIFICATIONS_UNDELIVERED._value.get() == before_counter + 5

    # Все просроченные остались в таблице в состоянии undelivered и больше не берутся в отправку.
    for nid in expired_ids:
        note = clean_database.get_notification(nid)
        assert note.state == NotificationState.UNDELIVERED
        assert clean_database.acknowledge_notification(nid, subscriber_id=client_id) is None

    assert clean_database.get_notification(fresh_id).state == NotificationState.PENDING
    assert clean_database.get_notification(delivered_old_id).state == NotificationState.DELIVERED

    claimed = clean_database.claim_due_notifications(client_id)
    assert [item.id for item in claimed] == [fresh_id]

    entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
    assert len(entries) == 5
    assert all(
        entry["level"] == "ERROR" and entry.get("client_id") == str(client_id) for entry in entries
    )
    assert {entry.get("notification_id") for entry in entries} == {str(nid) for nid in expired_ids}
    assert any(
        entry.get("notification_id") == str(expired_ids[0])
        and entry.get("operation_id") == str(op_id)
        for entry in entries
    )


def test_metrics_expose_states_retries_undelivered_and_open_connections(
    database_url: str,
    clean_database: PostgresNotifierDatabase,
    redis_url: str,
):
    """Метрики отражают состояния из БД, открытые WebSocket-соединения, ретраи и недоставленные."""
    client_id = uuid.uuid4()
    pending_id = uuid.uuid4()
    delivered_id = uuid.uuid4()
    cancelled_id = uuid.uuid4()
    undelivered_id = uuid.uuid4()

    for nid in (pending_id, delivered_id, cancelled_id, undelivered_id):
        clean_database.create_notification(
            notification_id=nid,
            subscriber_id=client_id,
            notification_type="file_change",
            payload={"id": str(nid)},
        )

    assert clean_database.acknowledge_notification(delivered_id, subscriber_id=client_id)
    other_revoked = uuid.uuid4()
    clean_database.create_notification(
        notification_id=uuid.uuid4(),
        subscriber_id=other_revoked,
        notification_type="file_change",
        payload={},
    )
    assert clean_database.cancel_pending_notifications(other_revoked) == 1
    assert clean_database.acknowledge_notification(cancelled_id, subscriber_id=client_id)
    _set_timestamps(database_url, undelivered_id, received_at=datetime.now(UTC) - timedelta(days=8))
    assert (
        len(
            clean_database.expire_old_notifications(
                max_delivery_seconds=7 * 24 * 3600,
            )
        )
        == 1
    )

    db = PostgresNotifierDatabase(database_url)
    pub = RedisSignalPublisher(redis_url)
    app = create_app(
        db,
        pub,
        make_settings(database_url, redis_url=redis_url, retry_initial_interval_seconds=1),
        subscribe_signals=True,
    )

    retries_before = NOTIFICATION_RETRIES._value.get()

    async def scenario() -> None:
        with _RunningServer(app) as server, httpx.Client(base_url=server.http_url) as http:
            _wait_until(lambda: app.state.hub.is_accepting)

            # До подключения: 0 открытых соединений и точные счетчики состояний в БД.
            body = http.get("/metrics").text
            assert 'notifier_notifications{state="pending"} 1.0' in body
            assert 'notifier_notifications{state="delivered"} 2.0' in body
            assert 'notifier_notifications{state="undelivered"} 1.0' in body
            assert 'notifier_notifications{state="cancelled"} 1.0' in body
            assert "notifier_open_connections 0.0" in body
            assert "notifier_notifications_undelivered_total" in body

            async with websockets.connect(
                server.ws_url, additional_headers=_ws_headers(client_id)
            ) as ws:
                _wait_until(lambda: app.state.hub.open_connections_count == 1)
                assert "notifier_open_connections 1.0" in http.get("/metrics").text

                # Первая отправка — не ретрай.
                first = json.loads(await asyncio.wait_for(ws.recv(), timeout=5.0))
                assert first["notification_id"] == str(pending_id)
                assert NOTIFICATION_RETRIES._value.get() == retries_before

                # Не подтверждаем, сдвигаем время и шлем сигнал -> вторая отправка = ретрай.
                _set_timestamps(
                    database_url, pending_id, next_attempt_at=datetime.now(UTC) - timedelta(days=1)
                )
                pub.publish_notifications_ready(client_id)
                second = json.loads(await asyncio.wait_for(ws.recv(), timeout=5.0))
                assert second["notification_id"] == str(pending_id)
                assert clean_database.get_notification(pending_id).attempts == 2
                _wait_until(lambda: NOTIFICATION_RETRIES._value.get() == retries_before + 1)
                assert (
                    f"notifier_notification_retries_total {retries_before + 1}"
                    in http.get("/metrics").text
                )

            _wait_until(lambda: app.state.hub.open_connections_count == 0)
            assert "notifier_open_connections 0.0" in http.get("/metrics").text

    asyncio.run(scenario())


def test_auth_block_order_closes_connections_across_all_instances_and_keeps_notifications(
    database_url: str,
    clean_database: PostgresNotifierDatabase,
    redis_url: str,
):
    """Блокировка закрывает соединения на всех экземплярах, не отменяя ожидающие уведомления."""
    blocked_client = uuid.uuid4()
    other_client = uuid.uuid4()
    note_id = uuid.uuid4()

    # Уведомление отложено в будущее, чтобы не мешать проверке закрытия соединений.
    clean_database.create_notification(
        notification_id=note_id,
        subscriber_id=blocked_client,
        notification_type="file_change",
        payload={"seq": 1},
    )
    _set_timestamps(
        database_url, note_id, next_attempt_at=datetime.now(UTC) + timedelta(minutes=30)
    )

    apps = [
        create_app(
            PostgresNotifierDatabase(database_url),
            RedisSignalPublisher(redis_url),
            make_settings(database_url, redis_url=redis_url),
            subscribe_signals=True,
        )
        for _ in range(2)
    ]

    async def scenario() -> None:
        with ExitStack() as stack:
            servers = [stack.enter_context(_RunningServer(app)) for app in apps]
            for app in apps:
                _wait_until(lambda a=app: a.state.hub.is_accepting)

            async with (
                websockets.connect(
                    servers[0].ws_url, additional_headers=_ws_headers(blocked_client)
                ) as ws_a,
                websockets.connect(
                    servers[1].ws_url, additional_headers=_ws_headers(blocked_client)
                ) as ws_b,
                websockets.connect(
                    servers[1].ws_url, additional_headers=_ws_headers(other_client)
                ) as ws_other,
            ):
                _wait_until(
                    lambda: (
                        apps[0].state.hub.has_connections(blocked_client)
                        and apps[1].state.hub.has_connections(blocked_client)
                        and apps[1].state.hub.has_connections(other_client)
                    )
                )

                # Подтверждаем, что уведомление осталось pending (и на подключении не исчезло).
                # На случай немедленной отправки на подключении считываем, но не подтверждаем.
                for ws in (ws_a, ws_b):
                    try:
                        await asyncio.wait_for(ws.recv(), timeout=0.3)
                    except TimeoutError:
                        pass

                with httpx.Client(base_url=servers[0].http_url) as http:
                    resp = http.post(
                        "/internal/auth-orders",
                        json={
                            "order_id": str(uuid.uuid4()),
                            "action": "block",
                            "client_id": str(blocked_client),
                            "client_name": "blocked-collector",
                            "extra_future_field": True,
                        },
                    )
                    assert resp.status_code == 204

                for ws in (ws_a, ws_b):
                    with pytest.raises(ConnectionClosed) as exc_info:
                        await asyncio.wait_for(ws.recv(), timeout=5.0)
                    assert exc_info.value.rcvd is not None
                    assert exc_info.value.rcvd.code == 4003

                # Соединение другого клиента осталось открытым.
                assert apps[1].state.hub.has_connections(other_client)
                await ws_other.ping()

                # Ожидающее уведомление заблокированного НЕ отменено.
                assert clean_database.get_notification(note_id).state == NotificationState.PENDING

    asyncio.run(scenario())


def test_auth_revoke_order_cancels_pending_closes_connections_and_is_idempotent(
    database_url: str,
    clean_database: PostgresNotifierDatabase,
):
    """Отзыв отменяет только `pending` отозванного, шлет сигнал закрытия; повтор безвреден."""
    revoked_client = uuid.uuid4()
    other_client = uuid.uuid4()

    pending_1 = uuid.uuid4()
    pending_2 = uuid.uuid4()
    delivered_id = uuid.uuid4()
    other_pending = uuid.uuid4()

    for nid, sub in (
        (pending_1, revoked_client),
        (pending_2, revoked_client),
        (delivered_id, revoked_client),
        (other_pending, other_client),
    ):
        clean_database.create_notification(
            notification_id=nid,
            subscriber_id=sub,
            notification_type="file_change",
            payload={"id": str(nid)},
        )
    assert clean_database.acknowledge_notification(delivered_id, subscriber_id=revoked_client)

    signals = RecordingSignalPublisher()
    app = create_app(PostgresNotifierDatabase(database_url), signals, make_settings(database_url))
    order_body = {
        "order_id": str(uuid.uuid4()),
        "action": "revoke",
        "client_id": str(revoked_client),
        "client_name": "revoked-collector",
        "unknown_field": "ignored",
    }

    with TestClient(app) as test_client:
        first = test_client.post("/internal/auth-orders", json=order_body)
        assert first.status_code == 204
        assert signals.close_signals == [revoked_client]

        assert clean_database.get_notification(pending_1).state == NotificationState.CANCELLED
        assert clean_database.get_notification(pending_2).state == NotificationState.CANCELLED
        assert clean_database.get_notification(delivered_id).state == NotificationState.DELIVERED
        assert clean_database.get_notification(other_pending).state == NotificationState.PENDING

        # Отмененные больше не берутся в отправку.
        assert clean_database.claim_due_notifications(revoked_client) == []

        # Повтор поручения идемпотентен.
        second = test_client.post("/internal/auth-orders", json=order_body)
        assert second.status_code == 204
        assert signals.close_signals == [revoked_client, revoked_client]
        assert clean_database.get_notification(delivered_id).state == NotificationState.DELIVERED
        assert clean_database.get_notification(other_pending).state == NotificationState.PENDING


def test_auth_order_not_confirmed_when_redis_or_db_unavailable_and_rejects_unknown_action(
    database_url: str,
    clean_database: PostgresNotifierDatabase,
    caplog: pytest.LogCaptureFixture,
):
    """При недоступном Redis или PostgreSQL поручение не подтверждается (503)."""
    client_id = uuid.uuid4()
    pending_id = uuid.uuid4()
    clean_database.create_notification(
        notification_id=pending_id,
        subscriber_id=client_id,
        notification_type="file_change",
        payload={},
    )

    signals = RecordingSignalPublisher()
    signals.down = True
    app = create_app(PostgresNotifierDatabase(database_url), signals, make_settings(database_url))

    with TestClient(app) as test_client:
        # Неподдерживаемое действие отклоняется 422, уведомление не тронуто.
        invalid = test_client.post(
            "/internal/auth-orders",
            json={
                "order_id": str(uuid.uuid4()),
                "action": "unblock",
                "client_id": str(client_id),
                "client_name": "collector",
            },
        )
        assert invalid.status_code == 422
        assert clean_database.get_notification(pending_id).state == NotificationState.PENDING

        # При недоступном Redis ни block, ни revoke не подтверждаются (503).
        for action in ("block", "revoke"):
            order_id = uuid.uuid4()
            with caplog.at_level(logging.ERROR, logger="notifier.orders"):
                failed = test_client.post(
                    "/internal/auth-orders",
                    json={
                        "order_id": str(order_id),
                        "action": action,
                        "client_id": str(client_id),
                        "client_name": "collector",
                    },
                )
            assert failed.status_code == 503
            assert failed.json() == {"code": "signal_channel_unavailable"}

            entries = [json.loads(JsonFormatter().format(r)) for r in caplog.records]
            assert any(
                e["level"] == "ERROR"
                and e.get("order_id") == str(order_id)
                and e.get("client_id") == str(client_id)
                for e in entries
            )

        # Когда Redis возвращается, повтор поручения подтверждается 204.
        signals.down = False
        recovered = test_client.post(
            "/internal/auth-orders",
            json={
                "order_id": str(uuid.uuid4()),
                "action": "revoke",
                "client_id": str(client_id),
                "client_name": "collector",
            },
        )
        assert recovered.status_code == 204
        assert signals.close_signals == [client_id]

    # При недоступном PostgreSQL поручение revoke также не подтверждается (503).
    postgres = PostgresContainer(POSTGRES_IMAGE, driver="psycopg").start()
    stopped_url = postgres.get_connection_url()
    migrate(stopped_url)
    postgres.stop()
    down_signals = RecordingSignalPublisher()
    down_app = create_app(
        PostgresNotifierDatabase(stopped_url, connect_timeout=2),
        down_signals,
        make_settings(stopped_url),
    )
    with TestClient(down_app) as down_client:
        resp = down_client.post(
            "/internal/auth-orders",
            json={
                "order_id": str(uuid.uuid4()),
                "action": "revoke",
                "client_id": str(client_id),
                "client_name": "collector",
            },
        )
        assert resp.status_code == 503
        assert resp.json() == {"code": "database_unavailable"}
        assert down_signals.close_signals == []
