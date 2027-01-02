"""Тесты WebSocket-соединений и координации экземпляров через сигналы Redis pub/sub."""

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
from typing import Any
from urllib.parse import urlparse

import pytest
import uvicorn
import websockets
from conftest import RecordingSignalPublisher, make_settings
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.testclient import WebSocketDenialResponse
from starlette.websockets import WebSocketDisconnect
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy
from websockets.exceptions import ConnectionClosed, InvalidStatus

from notifier.database.dto import NotificationState
from notifier.database.postgres import PostgresNotifierDatabase
from notifier.logs import JsonFormatter
from notifier.main import create_app
from notifier.signals import RedisSignalPublisher

REDIS_IMAGE = "redis:8.4-alpine"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def ws_headers(client_id: uuid.UUID, *, ttl_seconds: float = 3600.0) -> dict[str, str]:
    expires = (
        (datetime.now(UTC) + timedelta(seconds=ttl_seconds)).isoformat().replace("+00:00", "Z")
    )
    return {"X-Client-Id": str(client_id), "X-Client-Token-Expires-At": expires}


def wait_until(condition: Callable[[], bool], timeout: float = 10.0) -> None:
    started = time.monotonic()
    while not condition():
        assert time.monotonic() - started < timeout, "condition not reached"
        time.sleep(0.05)


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    """Настоящий Redis для проверки pub/sub между экземплярами."""
    container = (
        DockerContainer(REDIS_IMAGE)
        .with_exposed_ports(6379)
        .waiting_for(LogMessageWaitStrategy("Ready to accept connections").with_startup_timeout(30))
    )
    with container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/2"


class RunningServer:
    """Поднимает настоящий экземпляр uvicorn с WebSocket на локальном порту."""

    def __init__(self, app: FastAPI, *, ws_max_size: int = 4096) -> None:
        self.app = app
        self.port = free_port()
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=self.port,
            ws_max_size=ws_max_size,
            log_config=None,
            access_log=False,
        )
        self._server = uvicorn.Server(config)
        self._server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    @property
    def ws_url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/ws/notifications"

    def __enter__(self) -> RunningServer:
        self._thread.start()
        wait_until(lambda: self._server.started, timeout=10.0)
        return self

    def __exit__(self, *_: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10.0)


class ToggleableRedisProxy:
    """Локальный TCP-прокси к настоящему Redis для имитации обрыва и восстановления связи."""

    def __init__(self, target_redis_url: str) -> None:
        parsed = urlparse(target_redis_url)
        self._target_host = parsed.hostname or "127.0.0.1"
        self._target_port = parsed.port or 6379
        self._db = (parsed.path or "/2").lstrip("/") or "2"
        self.port = free_port()
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._blackhole = False

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}/{self._db}"

    def start(self) -> None:
        self._thread.start()
        self.enable()

    def stop(self) -> None:
        self.disable()
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5.0)
        self._loop.close()

    def enable(self) -> None:
        self._blackhole = False
        asyncio.run_coroutine_threadsafe(self._start_server(), self._loop).result(timeout=5.0)

    def disable(self) -> None:
        asyncio.run_coroutine_threadsafe(self._stop_server(), self._loop).result(timeout=5.0)

    def set_blackhole(self, enabled: bool) -> None:
        self._blackhole = enabled

    async def _start_server(self) -> None:
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._handle, host="127.0.0.1", port=self.port, reuse_address=True
        )

    async def _stop_server(self) -> None:
        for writer in list(self._writers):
            writer.close()
        self._writers.clear()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        try:
            up_reader, up_writer = await asyncio.open_connection(
                self._target_host, self._target_port
            )
        except OSError:
            client_writer.close()
            return
        self._writers.update({client_writer, up_writer})

        async def pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            try:
                while data := await src.read(4096):
                    if self._blackhole:
                        continue
                    dst.write(data)
                    await dst.drain()
            except OSError, asyncio.CancelledError:
                pass
            finally:
                dst.close()

        t1 = asyncio.create_task(pipe(client_reader, up_writer))
        t2 = asyncio.create_task(pipe(up_reader, client_writer))
        await asyncio.wait({t1, t2}, return_when=asyncio.FIRST_COMPLETED)
        for task in (t1, t2):
            task.cancel()
        self._writers.difference_update({client_writer, up_writer})


def test_handshake_rejects_invalid_headers_and_expired_token(
    database_url: str, clean_database: PostgresNotifierDatabase
):
    app = create_app(clean_database, RecordingSignalPublisher(), make_settings(database_url))
    client_id = uuid.uuid4()
    with TestClient(app) as tc:
        # Без заголовков.
        with pytest.raises(WebSocketDenialResponse) as exc_missing:
            with tc.websocket_connect("/ws/notifications"):
                pass
        assert exc_missing.value.status_code == 422
        assert exc_missing.value.json() == {"code": "invalid_headers"}

        # Невалидный UUID.
        with pytest.raises(WebSocketDenialResponse) as exc_bad_id:
            with tc.websocket_connect(
                "/ws/notifications",
                headers={
                    "X-Client-Id": "not-a-uuid",
                    "X-Client-Token-Expires-At": "2099-01-01T00:00:00Z",
                },
            ):
                pass
        assert exc_bad_id.value.status_code == 422

        # Время без часового пояса.
        with pytest.raises(WebSocketDenialResponse) as exc_naive:
            with tc.websocket_connect(
                "/ws/notifications",
                headers={
                    "X-Client-Id": str(client_id),
                    "X-Client-Token-Expires-At": "2099-01-01T00:00:00",
                },
            ):
                pass
        assert exc_naive.value.status_code == 422

        # Протухший токен.
        with pytest.raises(WebSocketDenialResponse) as exc_expired:
            with tc.websocket_connect(
                "/ws/notifications", headers=ws_headers(client_id, ttl_seconds=-10)
            ):
                pass
        assert exc_expired.value.status_code == 401
        assert exc_expired.value.json() == {"code": "token_expired"}


def test_eleventh_connection_is_rejected_immediately_and_other_client_allowed(
    database_url: str, clean_database: PostgresNotifierDatabase
):
    """Не больше 10 соединений сервиса-пользователя на экземпляр; одиннадцатое закрывается сразу."""
    app = create_app(clean_database, RecordingSignalPublisher(), make_settings(database_url))
    client_id = uuid.uuid4()
    other_client_id = uuid.uuid4()

    with TestClient(app) as tc:
        with ExitStack() as stack:
            sockets = [
                stack.enter_context(
                    tc.websocket_connect("/ws/notifications", headers=ws_headers(client_id))
                )
                for _ in range(10)
            ]
            assert len(sockets) == 10

            # Одиннадцатое соединение того же сервиса-пользователя отклоняется сразу.
            with pytest.raises(WebSocketDenialResponse) as exc_limit:
                with tc.websocket_connect("/ws/notifications", headers=ws_headers(client_id)):
                    pass
            assert exc_limit.value.status_code == 429
            assert exc_limit.value.json() == {"code": "too_many_connections"}

            # Другой сервис-пользователь может подключиться без ограничений соседа.
            with tc.websocket_connect("/ws/notifications", headers=ws_headers(other_client_id)):
                wait_until(lambda: app.state.hub.has_connections(other_client_id))

        # После закрытия соединений новый слот снова доступен.
        with tc.websocket_connect("/ws/notifications", headers=ws_headers(client_id)):
            wait_until(lambda: app.state.hub.has_connections(client_id))


def test_disconnected_interval_does_not_grow_and_connect_resets_and_flushes(
    database_url: str, clean_database: PostgresNotifierDatabase
):
    """Без подключения интервал не растет; при подключении расписание сбрасывается и всё уходит."""
    app = create_app(clean_database, RecordingSignalPublisher(), make_settings(database_url))
    client_id = uuid.uuid4()
    op_id = uuid.uuid4()
    n1 = uuid.uuid4()
    n2 = uuid.uuid4()

    first = clean_database.create_notification(
        notification_id=n1,
        subscriber_id=client_id,
        notification_type="file_change",
        payload={"operation_id": str(op_id), "change_type": "added"},
    )
    second = clean_database.create_notification(
        notification_id=n2,
        subscriber_id=client_id,
        notification_type="client_revoked",
        payload={"revoked_client_id": str(uuid.uuid4()), "subscriptions": []},
    )
    # Симулируем, что второе уведомление уже отложилось на долгий ретрай после прежних неудач.
    future = datetime.now(UTC) + timedelta(hours=4)
    clean_database.claim_due_notifications(client_id, limit=10, now=future)
    # Новое (первое) оставим с исходным расписанием, сбросив только для n1 через новую запись.
    n3 = uuid.uuid4()
    third = clean_database.create_notification(
        notification_id=n3,
        subscriber_id=client_id,
        notification_type="file_change",
        payload={"change_type": "deleted"},
    )
    before_interval = third.retry_interval_seconds
    before_next = third.next_attempt_at

    with TestClient(app) as tc:
        # Пока клиент не подключен, сигнал пропускается, и интервал не растет.
        asyncio.run(app.state.hub.on_notifications_ready(client_id))
        still_untouched = clean_database.get_notification(n3)
        assert still_untouched.retry_interval_seconds == before_interval
        assert still_untouched.next_attempt_at == before_next

        # Подключаемся: расписание сбрасывается одним запросом, и все 3 уходят сразу.
        with tc.websocket_connect("/ws/notifications", headers=ws_headers(client_id)) as ws:
            received = [ws.receive_json() for _ in range(3)]
            assert [item["notification_id"] for item in received] == [str(n1), str(n2), str(n3)]
            assert received[0]["type"] == "file_change"
            assert received[0]["payload"] == first.payload
            assert received[1]["type"] == "client_revoked"
            assert received[1]["payload"] == second.payload
            assert received[0]["received_at"].endswith("Z")

            # Подтверждаем первое уведомление (с лишним незнакомым полем — игнорируется).
            ws.send_json({"notification_id": str(n1), "unknown_future_field": 123})
            wait_until(
                lambda: clean_database.get_notification(n1).state == NotificationState.DELIVERED
            )

    # received_at не менялся при сбросе расписания; неподтвержденное n2 получило сброшенный ретрай.
    after_n2 = clean_database.get_notification(n2)
    assert after_n2.state == NotificationState.PENDING
    assert after_n2.received_at == second.received_at
    assert after_n2.retry_interval_seconds == 120


def test_connection_closes_on_token_expiry(
    database_url: str, clean_database: PostgresNotifierDatabase
):
    """Соединение автоматически закрывается по времени протухания bearer-token."""
    app = create_app(clean_database, RecordingSignalPublisher(), make_settings(database_url))
    client_id = uuid.uuid4()
    with TestClient(app) as tc:
        with tc.websocket_connect(
            "/ws/notifications", headers=ws_headers(client_id, ttl_seconds=0.25)
        ) as ws:
            with pytest.raises(WebSocketDisconnect) as exc:
                ws.receive_text()
            assert exc.value.code == 4001


def test_message_over_4kb_is_rejected_and_malformed_json_ignored(
    database_url: str, clean_database: PostgresNotifierDatabase, caplog: pytest.LogCaptureFixture
):
    """Сообщение больше 4 КБ закрывает соединение с 1009; битый JSON игнорируется без утечки."""
    app = create_app(clean_database, RecordingSignalPublisher(), make_settings(database_url))
    client_id = uuid.uuid4()
    nid = uuid.uuid4()
    clean_database.create_notification(
        notification_id=nid,
        subscriber_id=client_id,
        notification_type="file_change",
        payload={"change_type": "added"},
    )

    secret_junk = "secret-malformed-body-never-logged"
    with TestClient(app) as tc:
        with caplog.at_level(logging.WARNING):
            with tc.websocket_connect("/ws/notifications", headers=ws_headers(client_id)) as ws:
                msg = ws.receive_json()
                assert msg["notification_id"] == str(nid)

                # Битый JSON в пределах 4 КБ игнорируется, соединение остается открытым.
                ws.send_text(f"not-json-{secret_junk}")
                # Сообщение больше 4096 байт UTF-8 (включая многобайтовую кириллицу) отвергается.
                oversized = json.dumps({"notification_id": str(nid), "pad": "я" * 2100})
                assert len(oversized.encode("utf-8")) > 4096
                ws.send_text(oversized)
                with pytest.raises(WebSocketDisconnect) as exc:
                    ws.receive_text()
                assert exc.value.code == 1009

        # Уведомление из отвергнутого >4 КБ кадра не подтверждено; тело битого кадра не в логах.
        assert clean_database.get_notification(nid).state == NotificationState.PENDING
        formatted = [JsonFormatter().format(record) for record in caplog.records]
        assert all(secret_junk not in line for line in formatted)


def test_two_instances_deliver_each_notification_exactly_once_and_close_on_signal(
    database_url: str, redis_url: str, clean_database: PostgresNotifierDatabase
):
    """Два экземпляра с соединениями одного клиента: каждое уведомление уходит ровно с одного."""
    settings_a = make_settings(
        database_url,
        redis_url=redis_url,
        redis_health_check_interval=1.0,
        redis_reconnect_delay=0.2,
    )
    settings_b = make_settings(
        database_url,
        redis_url=redis_url,
        redis_health_check_interval=1.0,
        redis_reconnect_delay=0.2,
    )
    db_a = PostgresNotifierDatabase(database_url)
    db_b = PostgresNotifierDatabase(database_url)
    app_a = create_app(db_a, RecordingSignalPublisher(), settings_a, subscribe_signals=True)
    app_b = create_app(db_b, RecordingSignalPublisher(), settings_b, subscribe_signals=True)

    client_id = uuid.uuid4()
    other_client_id = uuid.uuid4()
    publisher = RedisSignalPublisher(redis_url, timeout=2.0)

    async def scenario(url_a: str, url_b: str) -> tuple[list[str], list[str]]:
        async with (
            websockets.connect(url_a, additional_headers=ws_headers(client_id)) as ws_a,
            websockets.connect(url_b, additional_headers=ws_headers(client_id)) as ws_b,
            websockets.connect(url_a, additional_headers=ws_headers(other_client_id)) as ws_other,
        ):
            # Ждем завершения регистрации и сброса расписания при подключении на обоих экземплярах.
            wait_until(
                lambda: (
                    app_a.state.hub.has_connections(client_id)
                    and app_b.state.hub.has_connections(client_id)
                    and app_a.state.hub.has_connections(other_client_id)
                )
            )
            # Вставляем 20 уведомлений и шлем один сигнал Redis обоим экземплярам.
            expected_ids = []
            for idx in range(20):
                nid = uuid.uuid4()
                expected_ids.append(str(nid))
                clean_database.create_notification(
                    notification_id=nid,
                    subscriber_id=client_id,
                    notification_type="file_change",
                    payload={"seq": idx},
                )
            publisher.publish_notifications_ready(client_id)

            got_a: list[str] = []
            got_b: list[str] = []

            async def drain(ws: Any, bucket: list[str]) -> None:
                while len(got_a) + len(got_b) < 20:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
                    except TimeoutError:
                        continue
                    frame = json.loads(raw)
                    bucket.append(frame["notification_id"])
                    await ws.send(json.dumps({"notification_id": frame["notification_id"]}))

            await asyncio.wait_for(
                asyncio.gather(drain(ws_a, got_a), drain(ws_b, got_b)), timeout=15.0
            )
            assert set(got_a).isdisjoint(set(got_b))
            assert set(got_a) | set(got_b) == set(expected_ids)

            # Сигнал «закрыть соединения» закрывает соединения client_id на обоих экземплярах.
            publisher.publish_close_connections(client_id)
            for ws in (ws_a, ws_b):
                with pytest.raises(ConnectionClosed) as exc:
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                assert exc.value.rcvd is not None
                assert exc.value.rcvd.code == 4003

            # Соединение другого клиента остается живым и принимает уведомления.
            other_nid = uuid.uuid4()
            clean_database.create_notification(
                notification_id=other_nid,
                subscriber_id=other_client_id,
                notification_type="file_change",
                payload={"other": True},
            )
            publisher.publish_notifications_ready(other_client_id)
            other_frame = json.loads(await asyncio.wait_for(ws_other.recv(), timeout=5.0))
            assert other_frame["notification_id"] == str(other_nid)
            return got_a, got_b

    try:
        with RunningServer(app_a) as srv_a, RunningServer(app_b) as srv_b:
            wait_until(lambda: app_a.state.hub.is_accepting and app_b.state.hub.is_accepting)
            asyncio.run(scenario(srv_a.ws_url, srv_b.ws_url))
    finally:
        publisher.close()

    # Все 20 уведомлений подтверждены и перешли в delivered.
    all_notes = clean_database.list_notifications(client_id)
    assert len(all_notes) == 20
    assert all(item.state == NotificationState.DELIVERED for item in all_notes)


def test_instance_without_client_connections_skips_redis_signal(
    database_url: str, redis_url: str, clean_database: PostgresNotifierDatabase
):
    """Экземпляр без соединений сервиса-пользователя сигнал пропускает и в БД не ходит."""
    claim_calls: list[uuid.UUID] = []

    class SpyDatabase(PostgresNotifierDatabase):
        def claim_due_notifications(self, subscriber_id: uuid.UUID, **kwargs: Any) -> Any:
            claim_calls.append(subscriber_id)
            return super().claim_due_notifications(subscriber_id, **kwargs)

    spy_db = SpyDatabase(database_url)
    settings = make_settings(
        database_url,
        redis_url=redis_url,
        redis_health_check_interval=1.0,
        redis_reconnect_delay=0.2,
    )
    app = create_app(spy_db, RecordingSignalPublisher(), settings, subscribe_signals=True)
    client_id = uuid.uuid4()
    nid = uuid.uuid4()
    clean_database.create_notification(
        notification_id=nid,
        subscriber_id=client_id,
        notification_type="file_change",
        payload={"change_type": "added"},
    )
    publisher = RedisSignalPublisher(redis_url, timeout=2.0)
    try:
        with RunningServer(app):
            wait_until(lambda: app.state.hub.is_accepting)
            publisher.publish_notifications_ready(client_id)
            time.sleep(0.4)
    finally:
        publisher.close()

    assert claim_calls == []
    assert clean_database.get_notification(nid).retry_interval_seconds == 60


def test_redis_loss_closes_connections_and_blocks_new_until_resubscribed(
    database_url: str, redis_url: str, clean_database: PostgresNotifierDatabase
):
    """При потере Redis соединения закрыты, новые не принимаются до его возвращения."""
    proxy = ToggleableRedisProxy(redis_url)
    proxy.start()
    settings = make_settings(
        database_url,
        redis_url=proxy.url,
        redis_timeout=0.5,
        redis_health_check_interval=0.4,
        redis_reconnect_delay=0.15,
    )
    app = create_app(
        PostgresNotifierDatabase(database_url),
        RecordingSignalPublisher(),
        settings,
        subscribe_signals=True,
    )
    client_id = uuid.uuid4()
    publisher = RedisSignalPublisher(redis_url, timeout=2.0)

    async def scenario(ws_url: str) -> None:
        # 1. При активной подписке соединение принимается.
        async with websockets.connect(ws_url, additional_headers=ws_headers(client_id)) as ws:
            # 2. Обрываем связь с Redis: соединение должно закрыться с 1013.
            proxy.disable()
            with pytest.raises(ConnectionClosed) as exc_closed:
                await asyncio.wait_for(ws.recv(), timeout=5.0)
            assert exc_closed.value.rcvd is not None
            assert exc_closed.value.rcvd.code == 1013

        # 3. Пока Redis недоступен, новые соединения не принимаются (503).
        assert not app.state.hub.is_accepting
        with pytest.raises(InvalidStatus) as exc_refused:
            async with websockets.connect(ws_url, additional_headers=ws_headers(client_id)):
                pass
        assert exc_refused.value.response.status_code == 503

        # 4. Возвращаем Redis: экземпляр сам переподписывается и снова принимает соединения.
        proxy.enable()
        wait_until(lambda: app.state.hub.is_accepting, timeout=10.0)

        nid = uuid.uuid4()
        clean_database.create_notification(
            notification_id=nid,
            subscriber_id=client_id,
            notification_type="file_change",
            payload={"recovered": True},
        )
        async with websockets.connect(ws_url, additional_headers=ws_headers(client_id)) as ws2:
            frame = json.loads(await asyncio.wait_for(ws2.recv(), timeout=5.0))
            assert frame["notification_id"] == str(nid)

            # 5. Проверяем и молчаливый обрыв (blackhole): PING обнаруживает потерю подписки.
            proxy.set_blackhole(True)
            with pytest.raises(ConnectionClosed) as exc_ping:
                await asyncio.wait_for(ws2.recv(), timeout=5.0)
            assert exc_ping.value.rcvd is not None
            assert exc_ping.value.rcvd.code == 1013

    try:
        with RunningServer(app) as srv:
            wait_until(lambda: app.state.hub.is_accepting, timeout=10.0)
            asyncio.run(scenario(srv.ws_url))
    finally:
        publisher.close()
        proxy.stop()


def test_uvicorn_enforces_4kb_limit_on_real_websocket(
    database_url: str, clean_database: PostgresNotifierDatabase
):
    """Реальный uvicorn с `ws_max_size=4096` отвергает кадры больше 4 КБ с кодом 1009."""
    settings = make_settings(database_url, ws_max_message_bytes=4096)
    app = create_app(PostgresNotifierDatabase(database_url), RecordingSignalPublisher(), settings)
    client_id = uuid.uuid4()

    async def scenario(ws_url: str) -> None:
        async with websockets.connect(ws_url, additional_headers=ws_headers(client_id)) as ws:
            await ws.send("a" * 4097)
            with pytest.raises(ConnectionClosed) as exc:
                await asyncio.wait_for(ws.recv(), timeout=5.0)
            assert exc.value.rcvd is not None
            assert exc.value.rcvd.code == 1009

    with RunningServer(app, ws_max_size=settings.ws_max_message_bytes) as srv:
        asyncio.run(scenario(srv.ws_url))


def test_single_instance_multiple_connections_delivers_each_notification_once(
    database_url: str, redis_url: str, clean_database: PostgresNotifierDatabase
):
    """Если у экземпляра несколько соединений клиента, уведомление уходит ровно в одно из них."""
    settings = make_settings(
        database_url,
        redis_url=redis_url,
        redis_health_check_interval=1.0,
        redis_reconnect_delay=0.2,
    )
    app = create_app(
        PostgresNotifierDatabase(database_url),
        RecordingSignalPublisher(),
        settings,
        subscribe_signals=True,
    )
    client_id = uuid.uuid4()
    publisher = RedisSignalPublisher(redis_url, timeout=2.0)

    async def scenario(ws_url: str) -> None:
        async with (
            websockets.connect(ws_url, additional_headers=ws_headers(client_id)) as ws1,
            websockets.connect(ws_url, additional_headers=ws_headers(client_id)) as ws2,
        ):
            wait_until(lambda: len(app.state.hub._connections.get(client_id, ())) == 2)
            expected_ids = []
            for idx in range(10):
                nid = uuid.uuid4()
                expected_ids.append(str(nid))
                clean_database.create_notification(
                    notification_id=nid,
                    subscriber_id=client_id,
                    notification_type="file_change",
                    payload={"seq": idx},
                )
            publisher.publish_notifications_ready(client_id)

            got1: list[str] = []
            got2: list[str] = []

            async def drain(ws: Any, bucket: list[str]) -> None:
                while len(got1) + len(got2) < 10:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.3)
                    except TimeoutError:
                        continue
                    bucket.append(json.loads(raw)["notification_id"])

            await asyncio.wait_for(asyncio.gather(drain(ws1, got1), drain(ws2, got2)), timeout=10.0)
            assert set(got1).isdisjoint(set(got2))
            assert set(got1) | set(got2) == set(expected_ids)
            # Round-robin распределяет уведомления между обоими соединениями.
            assert len(got1) == 5 and len(got2) == 5

    try:
        with RunningServer(app) as srv:
            wait_until(lambda: app.state.hub.is_accepting)
            asyncio.run(scenario(srv.ws_url))
    finally:
        publisher.close()


def test_service_starts_without_redis_and_accepts_after_redis_appears(
    database_url: str, redis_url: str, clean_database: PostgresNotifierDatabase
):
    """Сервис стартует при недоступном Redis, отвечает на /metrics и ждет подписки для WebSocket."""
    import urllib.request

    proxy = ToggleableRedisProxy(redis_url)
    proxy.start()
    proxy.disable()
    settings = make_settings(
        database_url,
        redis_url=proxy.url,
        redis_timeout=0.4,
        redis_health_check_interval=0.5,
        redis_reconnect_delay=0.15,
    )
    app = create_app(
        PostgresNotifierDatabase(database_url),
        RecordingSignalPublisher(),
        settings,
        subscribe_signals=True,
    )
    client_id = uuid.uuid4()

    async def scenario(base_http: str, ws_url: str) -> None:
        # Пока Redis недоступен, /metrics отвечает 200, а WebSocket отклоняется с 503.
        with urllib.request.urlopen(f"{base_http}/metrics", timeout=5) as resp:
            assert resp.status == 200
        with pytest.raises(InvalidStatus) as exc:
            async with websockets.connect(ws_url, additional_headers=ws_headers(client_id)):
                pass
        assert exc.value.response.status_code == 503

        # После запуска Redis подписка устанавливается и WebSocket принимается.
        proxy.enable()
        wait_until(lambda: app.state.hub.is_accepting, timeout=10.0)
        async with websockets.connect(ws_url, additional_headers=ws_headers(client_id)):
            wait_until(lambda: app.state.hub.has_connections(client_id))

    try:
        with RunningServer(app) as srv:
            asyncio.run(scenario(f"http://127.0.0.1:{srv.port}", srv.ws_url))
    finally:
        proxy.stop()
