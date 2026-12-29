import json
import logging
import threading
import uuid
from datetime import UTC, datetime, timedelta

import httpx2 as httpx
import pytest
from conftest import TEST_TOKEN_KEY, unique_name
from fastapi.testclient import TestClient
from race import race
from sqlalchemy import NullPool, create_engine, text

from auth.database.dto import OutboxOrderDTO, OutboxTarget
from auth.database.postgres import PostgresAuthDatabase
from auth.logs import JsonFormatter
from auth.main import create_app
from auth.metrics import OUTBOX_OVERDUE_TOTAL
from auth.outbox import (
    OUTBOX_ORDER_PATH,
    BackgroundOutboxDispatcher,
    HttpOutboxSender,
    OutboxDelivery,
    OutboxSender,
)
from auth.resend_outbox import main as resend_main
from auth.settings import CelerySettings, WorkerSettings
from auth.tasks import create_celery, register_tasks


def _exec_sql(database_url: str, query: str, params: dict | None = None) -> list[dict]:
    engine = create_engine(database_url, poolclass=NullPool)
    try:
        with engine.begin() as connection:
            result = connection.execute(text(query), params or {})
            if result.returns_rows:
                return [dict(row) for row in result.mappings()]
            return []
    finally:
        engine.dispose()


def _register_client(client: TestClient, name: str) -> tuple[str, str]:
    created = client.post("/applications", json={"name": name, "description": "Тестовый сервис"})
    assert created.status_code == 201
    app_id = created.json()["application_id"]
    assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200
    body = client.get(f"/applications/{app_id}").json()
    return body["client_id"], body["secret"]


def _orders_for_client(database_url: str, client_id: str) -> list[dict]:
    return _exec_sql(
        database_url,
        "SELECT id, target, action, client_id, client_name, state, attempts, "
        "next_attempt_at, delivered_at, created_at, updated_at "
        "FROM outbox_orders WHERE client_id = :cid ORDER BY target",
        {"cid": client_id},
    )


def _make_worker_settings(database_url: str, **overrides: object) -> WorkerSettings:
    defaults: dict[str, object] = {
        "database_url": database_url,
        "subscriptions_url": "http://subscriptions.test",
        "notifier_url": "http://notifier.test",
        "outbox_retry_delay": 10.0,
        "outbox_retry_max_delay": 100.0,
        "outbox_overdue_threshold": 300.0,
        "outbox_batch_size": 50,
    }
    defaults.update(overrides)
    return WorkerSettings.model_validate(defaults)


class RecordingReceiver:
    """HTTP-заглушка получателей `subscriptions` и `notifier` поверх `httpx.MockTransport`."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, dict]] = []
        self.status_code: int = 204
        self.connect_error: bool = False
        self.started = threading.Event()
        self.release: threading.Event | None = None
        self._lock = threading.Lock()

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.started.set()
        if self.release is not None:
            self.release.wait(timeout=5.0)
        if self.connect_error:
            raise httpx.ConnectError("receiver unreachable", request=request)
        body = json.loads(request.content)
        with self._lock:
            self.requests.append((str(request.url), request.method, body))
        return httpx.Response(self.status_code, request=request)

    def make_sender(self) -> HttpOutboxSender:
        return HttpOutboxSender(
            subscriptions_url="http://subscriptions.test",
            notifier_url="http://notifier.test",
            http_client=httpx.Client(transport=httpx.MockTransport(self.handle)),
        )


def test_immediate_delivery_after_commit_does_not_block_response(database_url: str):
    receiver = RecordingReceiver()
    receiver.release = threading.Event()

    db = PostgresAuthDatabase(database_url)
    delivery = OutboxDelivery(db, receiver.make_sender())
    dispatcher = BackgroundOutboxDispatcher(delivery)
    app = create_app(db, token_key=TEST_TOKEN_KEY, outbox_dispatcher=dispatcher)

    with TestClient(app) as test_client:
        name = unique_name("immediate")
        client_id, secret = _register_client(test_client, name)

        # Ответ на блокировку приходит немедленно, пока получатель еще держит запрос.
        blocked = test_client.post(f"/admin/clients/{client_id}/block")
        assert blocked.status_code == 200
        assert receiver.started.wait(timeout=3.0)
        assert _orders_for_client(database_url, client_id)[0]["state"] == "pending"

        # Отпускаем получатель и дожидаемся завершения фоновой доставки.
        receiver.release.set()
        receiver.release = None
        dispatcher.close(wait=True)

        orders = _orders_for_client(database_url, client_id)
        assert len(orders) == 1
        assert orders[0]["state"] == "delivered"
        assert orders[0]["attempts"] == 1
        assert orders[0]["delivered_at"] is not None

        assert receiver.requests == [
            (
                f"http://notifier.test{OUTBOX_ORDER_PATH}",
                "POST",
                {
                    "order_id": str(orders[0]["id"]),
                    "action": "block",
                    "client_id": client_id,
                    "client_name": name,
                },
            )
        ]

        # Проверяем, что новый диспетчер доставляет оба поручения при самоотзыве.
        receiver2 = RecordingReceiver()
        db2 = PostgresAuthDatabase(database_url)
        dispatcher2 = BackgroundOutboxDispatcher(OutboxDelivery(db2, receiver2.make_sender()))
        with TestClient(
            create_app(db2, token_key=TEST_TOKEN_KEY, outbox_dispatcher=dispatcher2)
        ) as c2:
            assert c2.post(f"/admin/clients/{client_id}/unblock").status_code == 200
            token = c2.post("/tokens", json={"client_id": client_id, "secret": secret}).json()[
                "access_token"
            ]
            assert (
                c2.post(
                    "/clients/me/revoke", headers={"Authorization": f"Bearer {token}"}
                ).status_code
                == 200
            )
            dispatcher2.close(wait=True)

        sent_urls = {(url, payload["action"]) for url, _, payload in receiver2.requests}
        assert sent_urls == {
            (f"http://subscriptions.test{OUTBOX_ORDER_PATH}", "revoke"),
            (f"http://notifier.test{OUTBOX_ORDER_PATH}", "revoke"),
        }
        # Все доставленные поручения остаются в таблице (хранятся не меньше глубины восстановления).
        all_orders = _orders_for_client(database_url, client_id)
        assert len(all_orders) == 3
        assert all(order["state"] == "delivered" for order in all_orders)


def test_crash_between_commit_and_send_is_recovered_by_celery_task(
    client: TestClient, database_url: str
):
    # `client` из conftest не имеет диспетчера — это имитирует падение сразу после коммита.
    name = unique_name("crash-after-commit")
    client_id, _ = _register_client(client, name)
    assert (
        client.post(
            f"/admin/clients/{client_id}/revoke", json={"reason": "Тест падения"}
        ).status_code
        == 200
    )

    orders_before = _orders_for_client(database_url, client_id)
    assert len(orders_before) == 2
    assert all(o["state"] == "pending" and o["attempts"] == 0 for o in orders_before)

    receiver = RecordingReceiver()
    db = PostgresAuthDatabase(database_url)
    try:
        settings = _make_worker_settings(database_url)
        celery_app = create_celery(settings)
        delivery = OutboxDelivery.from_settings(db, settings, sender=receiver.make_sender())
        register_tasks(celery_app, settings, db, delivery)

        celery_app.tasks["auth.deliver_outbox_orders"].apply().get()
    finally:
        db.close()

    orders_after = _orders_for_client(database_url, client_id)
    assert all(o["state"] == "delivered" and o["delivered_at"] is not None for o in orders_after)
    assert {
        (url, payload["client_id"], payload["client_name"], payload["action"])
        for url, _, payload in receiver.requests
        if payload["client_id"] == client_id
    } == {
        (f"http://subscriptions.test{OUTBOX_ORDER_PATH}", client_id, name, "revoke"),
        (f"http://notifier.test{OUTBOX_ORDER_PATH}", client_id, name, "revoke"),
    }


def test_unavailable_receiver_retries_with_exponential_backoff_up_to_max_and_delivers(
    client: TestClient, database_url: str
):
    client_id, _ = _register_client(client, unique_name("backoff"))
    assert client.post(f"/admin/clients/{client_id}/block").status_code == 200
    [order] = _orders_for_client(database_url, client_id)
    order_id = str(order["id"])

    receiver = RecordingReceiver()
    receiver.connect_error = True
    db = PostgresAuthDatabase(database_url)
    try:
        settings = _make_worker_settings(
            database_url, outbox_retry_delay=10.0, outbox_retry_max_delay=100.0
        )
        celery_app = create_celery(settings)
        delivery = OutboxDelivery.from_settings(db, settings, sender=receiver.make_sender())
        register_tasks(celery_app, settings, db, delivery)

        delays: list[int] = []
        for expected_attempts in range(1, 7):
            _exec_sql(
                database_url,
                "UPDATE outbox_orders SET next_attempt_at = now() - interval '1 second' "
                "WHERE id = :oid",
                {"oid": order_id},
            )
            celery_app.tasks["auth.deliver_outbox_orders"].apply().get()
            [row] = _orders_for_client(database_url, client_id)
            assert row["state"] == "pending"
            assert row["attempts"] == expected_attempts
            delays.append(round((row["next_attempt_at"] - row["updated_at"]).total_seconds()))

        assert delays == [10, 20, 40, 80, 100, 100]

        # До наступления next_attempt_at повторная отправка не выполняется.
        receiver.connect_error = False
        receiver.status_code = 500
        celery_app.tasks["auth.deliver_outbox_orders"].apply().get()
        assert _orders_for_client(database_url, client_id)[0]["attempts"] == 6

        # После длительной недоступности (1000 попыток) нет переполнения и нет предельного срока.
        _exec_sql(
            database_url,
            "UPDATE outbox_orders SET attempts = 1000, "
            "next_attempt_at = now() - interval '1 second' WHERE id = :oid",
            {"oid": order_id},
        )
        celery_app.tasks["auth.deliver_outbox_orders"].apply().get()
        [after_500] = _orders_for_client(database_url, client_id)
        assert after_500["state"] == "pending"
        assert after_500["attempts"] == 1001
        assert (
            round((after_500["next_attempt_at"] - after_500["updated_at"]).total_seconds()) == 100
        )

        # Получатель возвращается и подтверждает поручение.
        receiver.status_code = 204
        _exec_sql(
            database_url,
            "UPDATE outbox_orders SET next_attempt_at = now() - interval '1 second' "
            "WHERE id = :oid",
            {"oid": order_id},
        )
        celery_app.tasks["auth.deliver_outbox_orders"].apply().get()
        [delivered] = _orders_for_client(database_url, client_id)
        assert delivered["state"] == "delivered"
        assert delivered["delivered_at"] is not None
    finally:
        db.close()


def test_overdue_order_logs_error_and_updates_metrics(
    client: TestClient, database_url: str, caplog: pytest.LogCaptureFixture
):
    # Сбрасываем чужие ожидающие поручения из предыдущих тестов, чтобы точно проверить возраст.
    _exec_sql(
        database_url,
        "UPDATE outbox_orders SET state = 'delivered', delivered_at = now() "
        "WHERE state = 'pending'",
    )
    assert "auth_outbox_oldest_pending_age_seconds 0.0" in client.get("/metrics").text

    fresh_cid, _ = _register_client(client, unique_name("fresh-order"))
    overdue_cid, _ = _register_client(client, unique_name("overdue-order"))
    assert client.post(f"/admin/clients/{fresh_cid}/block").status_code == 200
    assert client.post(f"/admin/clients/{overdue_cid}/block").status_code == 200

    [overdue_order] = _orders_for_client(database_url, overdue_cid)
    _exec_sql(
        database_url,
        "UPDATE outbox_orders SET created_at = now() - interval '600 seconds', "
        "next_attempt_at = now() - interval '1 second' WHERE id = :oid",
        {"oid": str(overdue_order["id"])},
    )

    metrics_text = client.get("/metrics").text
    assert 'auth_outbox_orders{state="pending"} 2.0' in metrics_text
    age_line = next(
        line
        for line in metrics_text.splitlines()
        if line.startswith("auth_outbox_oldest_pending_age_seconds ")
    )
    assert float(age_line.split()[1]) >= 595.0

    receiver = RecordingReceiver()
    receiver.status_code = 503
    db = PostgresAuthDatabase(database_url)
    before_overdue = OUTBOX_OVERDUE_TOTAL.labels("notifier", "block")._value.get()
    try:
        delivery = OutboxDelivery(
            db, receiver.make_sender(), retry_delay=10.0, overdue_threshold=300.0
        )
        with caplog.at_level(logging.WARNING, logger="auth.outbox"):
            delivery.deliver_due_batch()
    finally:
        db.close()

    after_overdue = OUTBOX_OVERDUE_TOTAL.labels("notifier", "block")._value.get()
    assert after_overdue == before_overdue + 1

    formatter = JsonFormatter()
    logs = [json.loads(formatter.format(r)) for r in caplog.records if r.name == "auth.outbox"]
    assert any(
        entry["level"] == "ERROR" and entry.get("client_id") == overdue_cid for entry in logs
    )
    assert any(
        entry["level"] == "WARNING" and entry.get("client_id") == fresh_cid for entry in logs
    )
    assert not any(
        entry["level"] == "ERROR" and entry.get("client_id") == fresh_cid for entry in logs
    )


def test_batch_isolation_one_crashing_order_does_not_block_others(
    client: TestClient, database_url: str
):
    c1, _ = _register_client(client, unique_name("batch-broken"))
    c2, _ = _register_client(client, unique_name("batch-ok"))
    assert client.post(f"/admin/clients/{c1}/block").status_code == 200
    assert client.post(f"/admin/clients/{c2}/block").status_code == 200

    class PartiallyCrashingSender(OutboxSender):
        def send(self, order: OutboxOrderDTO) -> None:
            if str(order.client_id) == c1:
                raise RuntimeError("unexpected bug")

        def close(self) -> None:
            return None

    db = PostgresAuthDatabase(database_url)
    try:
        delivery = OutboxDelivery(db, PartiallyCrashingSender(), batch_size=50)
        delivery.deliver_due_batch()
    finally:
        db.close()

    assert _orders_for_client(database_url, c1)[0]["state"] == "pending"
    assert _orders_for_client(database_url, c2)[0]["state"] == "delivered"


def test_resend_command_replays_delivered_and_pending_orders_since_t(
    client: TestClient, database_url: str
):
    old_cid, _ = _register_client(client, unique_name("resend-old"))
    recent_del_cid, _ = _register_client(client, unique_name("resend-recent-del"))
    recent_pend_cid, _ = _register_client(client, unique_name("resend-recent-pend"))

    assert client.post(f"/admin/clients/{old_cid}/block").status_code == 200
    assert (
        client.post(f"/admin/clients/{recent_del_cid}/revoke", json={"reason": "Тест"}).status_code
        == 200
    )
    assert client.post(f"/admin/clients/{recent_pend_cid}/block").status_code == 200

    now = datetime.now(UTC)
    cutoff = now - timedelta(minutes=30)

    # Старое поручение создано до T и уже доставлено — не должно переотправляться.
    _exec_sql(
        database_url,
        "UPDATE outbox_orders SET created_at = :ts, state = 'delivered', delivered_at = :ts "
        "WHERE client_id = :cid",
        {"ts": now - timedelta(hours=2), "cid": old_cid},
    )
    # Недавние поручения созданы после T: два уже доставлены, одно еще в ожидании.
    _exec_sql(
        database_url,
        "UPDATE outbox_orders SET created_at = :ts, state = 'delivered', delivered_at = :ts "
        "WHERE client_id = :cid",
        {"ts": now - timedelta(minutes=10), "cid": recent_del_cid},
    )
    _exec_sql(
        database_url,
        "UPDATE outbox_orders SET created_at = :ts, state = 'pending', "
        "next_attempt_at = now() + interval '1 hour' WHERE client_id = :cid",
        {"ts": now - timedelta(minutes=5), "cid": recent_pend_cid},
    )

    receiver = RecordingReceiver()
    db = PostgresAuthDatabase(database_url)
    try:
        settings = _make_worker_settings(database_url)
        exit_code = resend_main(
            ["--since", cutoff.isoformat()],
            settings=settings,
            database=db,
            sender=receiver.make_sender(),
        )
        assert exit_code == 0

        sent_by_client = {
            (payload["client_id"], payload["action"], url)
            for url, _, payload in receiver.requests
            if payload["client_id"] in {old_cid, recent_del_cid, recent_pend_cid}
        }
        assert sent_by_client == {
            (recent_del_cid, "revoke", f"http://subscriptions.test{OUTBOX_ORDER_PATH}"),
            (recent_del_cid, "revoke", f"http://notifier.test{OUTBOX_ORDER_PATH}"),
            (recent_pend_cid, "block", f"http://notifier.test{OUTBOX_ORDER_PATH}"),
        }
        assert all(
            o["state"] == "delivered" for o in _orders_for_client(database_url, recent_del_cid)
        )
        assert _orders_for_client(database_url, recent_pend_cid)[0]["state"] == "delivered"

        # Фильтр --target переотправляет только выбранному сервису.
        receiver_sub = RecordingReceiver()
        exit_sub = resend_main(
            ["--since", cutoff.isoformat(), "--target", OutboxTarget.SUBSCRIPTIONS.value],
            settings=settings,
            database=db,
            sender=receiver_sub.make_sender(),
        )
        assert exit_sub == 0
        assert all(
            url == f"http://subscriptions.test{OUTBOX_ORDER_PATH}"
            for url, _, _ in receiver_sub.requests
        )
        assert any(p["client_id"] == recent_del_cid for _, _, p in receiver_sub.requests)

        # Если получатель недоступен при переотправке, команда возвращает код 1 и оставляет pending.
        receiver_down = RecordingReceiver()
        receiver_down.status_code = 503
        exit_fail = resend_main(
            ["--since", cutoff.isoformat(), "--target", OutboxTarget.SUBSCRIPTIONS.value],
            settings=settings,
            database=db,
            sender=receiver_down.make_sender(),
        )
        assert exit_fail == 1
        sub_order = next(
            o
            for o in _orders_for_client(database_url, recent_del_cid)
            if o["target"] == "subscriptions"
        )
        assert sub_order["state"] == "pending"
        assert sub_order["delivered_at"] is None
    finally:
        db.close()

    # Время без часового пояса отклоняется парсером аргументов.
    with pytest.raises(SystemExit) as exc_info:
        resend_main(["--since", "2026-12-28T10:00:00"])
    assert exc_info.value.code != 0


def test_delete_old_applications_removes_only_old_rejected_and_issued(
    client: TestClient, database_url: str
):
    def create_app_in_state(target_state: str, *, old: bool) -> str:
        resp = client.post(
            "/applications", json={"name": unique_name(f"clean-{target_state}"), "description": "d"}
        )
        assert resp.status_code == 201
        app_id = resp.json()["application_id"]
        if target_state == "rejected":
            assert (
                client.post(
                    f"/admin/applications/{app_id}/reject", json={"reason": "Нет"}
                ).status_code
                == 200
            )
        elif target_state in {"approved", "issued"}:
            assert client.post(f"/admin/applications/{app_id}/approve").status_code == 200
            if target_state == "issued":
                assert client.get(f"/applications/{app_id}").status_code == 200
        if old:
            _exec_sql(
                database_url,
                "UPDATE applications SET created_at = now() - interval '60 days', "
                "updated_at = now() - interval '60 days' WHERE id = :aid",
                {"aid": app_id},
            )
        return app_id

    old_rejected = create_app_in_state("rejected", old=True)
    old_issued = create_app_in_state("issued", old=True)
    old_pending = create_app_in_state("pending", old=True)
    old_approved = create_app_in_state("approved", old=True)
    recent_rejected = create_app_in_state("rejected", old=False)
    recent_issued = create_app_in_state("issued", old=False)

    db = PostgresAuthDatabase(database_url)
    try:
        settings = _make_worker_settings(
            database_url, applications_retention_seconds=30 * 24 * 3600
        )
        celery_app = create_celery(settings)
        delivery = OutboxDelivery.from_settings(
            db, settings, sender=RecordingReceiver().make_sender()
        )
        register_tasks(celery_app, settings, db, delivery)

        deleted_first = celery_app.tasks["auth.delete_old_applications"].apply().get()
        deleted_second = celery_app.tasks["auth.delete_old_applications"].apply().get()
    finally:
        db.close()

    assert deleted_first >= 2
    assert deleted_second == 0

    for removed_id in (old_rejected, old_issued):
        assert client.get(f"/applications/{removed_id}").status_code == 404
    for kept_id in (old_pending, old_approved, recent_rejected, recent_issued):
        assert client.get(f"/applications/{kept_id}").status_code == 200


def test_concurrent_delivery_marking_is_idempotent(client: TestClient, database_url: str):
    cid, _ = _register_client(client, unique_name("race-deliver"))
    assert client.post(f"/admin/clients/{cid}/block").status_code == 200
    order_id = uuid.UUID(str(_orders_for_client(database_url, cid)[0]["id"]))

    db1 = PostgresAuthDatabase(database_url)
    db2 = PostgresAuthDatabase(database_url)
    try:
        r1, r2 = race(
            lambda: db1.mark_outbox_order_delivered(order_id),
            lambda: db2.mark_outbox_order_delivered(order_id),
        )
        assert (r1 is not None) ^ (r2 is not None)
        # Опоздавшая запись неудачи не возвращает доставленное поручение в pending.
        assert (
            db1.record_outbox_attempt_failed(order_id, retry_delay=10.0, retry_max_delay=100.0)
            is None
        )
    finally:
        db1.close()
        db2.close()


def test_celery_configuration_uses_own_queue_acks_late_and_schedule():
    settings = CelerySettings(
        redis_url="redis://redis:6379/1",
        outbox_check_interval=15.0,
        applications_cleanup_interval=1800.0,
    )
    app = create_celery(settings)

    assert app.conf.task_default_queue == "auth"
    assert app.conf.task_acks_late is True
    assert app.conf.task_ignore_result is True
    assert app.conf.worker_pool == "threads"
    schedule = {entry["task"]: entry["schedule"] for entry in app.conf.beat_schedule.values()}
    assert schedule == {
        "auth.deliver_outbox_orders": 15.0,
        "auth.delete_old_applications": 1800.0,
    }
