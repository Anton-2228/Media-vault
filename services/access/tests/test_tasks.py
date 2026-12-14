import uuid
from datetime import UTC, datetime, timedelta

from celery import Celery
from conftest import wrapper_client
from fake_wrapper import FakeWrapper

from access.settings import Settings
from access.tasks import create_celery


def celery(wrapper: FakeWrapper, settings: Settings) -> Celery:
    return create_celery(settings, wrapper_client(wrapper))


def test_tasks_go_to_the_own_queue_and_are_acknowledged_after_execution(
    wrapper: FakeWrapper, settings: Settings
):
    app = celery(wrapper, settings.model_copy(update={"expired_ids_cleanup_interval": 15}))

    assert app.conf.task_default_queue == "access"
    assert app.conf.task_acks_late is True
    assert app.conf.beat_schedule["delete-expired-operation-ids"] == {
        "task": "access.delete_expired_operation_ids",
        "schedule": 15,
    }


def test_expired_ids_are_deleted_and_a_repeat_changes_nothing(
    wrapper: FakeWrapper, settings: Settings
):
    now = datetime.now(UTC)
    expired, alive = str(uuid.uuid4()), str(uuid.uuid4())
    for operation_id, expires_at in [(expired, now - timedelta(1)), (alive, now + timedelta(1))]:
        wrapper.issued[operation_id] = {
            "id": operation_id,
            "client_id": str(uuid.uuid4()),
            "expires_at": expires_at.isoformat(),
        }
    task = celery(wrapper, settings).tasks["access.delete_expired_operation_ids"]

    # apply выполняет задачу в этом процессе, без брокера.
    task.apply().get()
    task.apply().get()

    assert set(wrapper.issued) == {alive}
    assert wrapper.calls("POST", "/issued-ids/delete-expired") == 2
