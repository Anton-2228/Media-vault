import json
import logging
import uuid
from datetime import UTC, datetime, timedelta

import httpx2 as httpx
import pytest
from celery import Celery
from conftest import (
    RecordingProducer,
    build_client,
    result,
    result_consumer,
    upload_body,
    upload_in,
    wrapper_client,
)
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient
from test_downloads import create_download, stored

from access.metrics import JOBS_RESENT, JOBS_STUCK, OPERATIONS_PICKED_UP, TRASH_UNCLEANED
from access.owner import OwnerActions
from access.settings import Settings
from access.tasks import create_celery, register_tasks


@pytest.fixture
def owner(wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings) -> OwnerActions:
    return OwnerActions.from_settings(wrapper_client(wrapper), producer, settings)


def celery(wrapper: FakeWrapper, settings: Settings, owner: OwnerActions) -> Celery:
    app = create_celery(settings)
    register_tasks(app, settings, wrapper_client(wrapper), owner)
    return app


def run(app: Celery, name: str) -> None:
    # apply выполняет задачу в этом процессе, без брокера.
    app.tasks[f"access.{name}"].apply().get()


def jobs(producer: RecordingProducer, settings: Settings) -> list[dict]:
    return [message for topic, _, message in producer.messages if topic == settings.jobs_topic]


def test_tasks_go_to_the_own_queue_and_are_acknowledged_after_execution(
    wrapper: FakeWrapper, settings: Settings, owner: OwnerActions
):
    settings = settings.model_copy(
        update={
            "expired_ids_cleanup_interval": 15,
            "operations_check_interval": 5,
            "leftovers_cleanup_interval": 600,
        }
    )
    app = celery(wrapper, settings, owner)

    assert app.conf.task_default_queue == "access"
    assert app.conf.task_acks_late is True
    assert app.conf.worker_pool == "threads"
    schedule = {entry["task"]: entry["schedule"] for entry in app.conf.beat_schedule.values()}
    assert schedule == {
        "access.delete_expired_operation_ids": 15,
        "access.handle_expired": 5,
        "access.act_for_lost_results": 5,
        "access.resend_jobs": 5,
        "access.clean_leftovers": 600,
    }


def test_expired_ids_are_deleted_and_a_repeat_changes_nothing(
    wrapper: FakeWrapper, settings: Settings, owner: OwnerActions
):
    now = datetime.now(UTC)
    expired, alive = str(uuid.uuid4()), str(uuid.uuid4())
    for operation_id, expires_at in [(expired, now - timedelta(1)), (alive, now + timedelta(1))]:
        wrapper.issued[operation_id] = {
            "id": operation_id,
            "client_id": str(uuid.uuid4()),
            "expires_at": expires_at.isoformat(),
        }
    app = celery(wrapper, settings, owner)

    run(app, "delete_expired_operation_ids")
    run(app, "delete_expired_operation_ids")

    assert set(wrapper.issued) == {alive}
    assert wrapper.calls("POST", "/issued-ids/delete-expired") == 2


def test_leftovers_are_cleaned_with_the_max_transfer_duration_as_the_age(
    wrapper: FakeWrapper,
    settings: Settings,
    owner: OwnerActions,
    caplog: pytest.LogCaptureFixture,
):
    app = celery(wrapper, settings, owner)

    with caplog.at_level(logging.INFO, logger="access.tasks"):
        run(app, "clean_leftovers")

    [request] = wrapper.requests
    assert (request.method, request.url.path) == ("POST", "/storage/clean-leftovers")
    assert json.loads(request.content) == {"partial_older_than": settings.max_transfer_duration}
    [record] = [r for r in caplog.records if r.name == "access.tasks"]
    assert (record.levelno, record.partial_files, record.temp_directories) == (logging.INFO, 1, 2)


def test_upload_expired_in_created_ends_rolled_back_with_name_lock_and_token_released(
    client: TestClient,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
    owner: OwnerActions,
):
    expired = client.post("/uploads", json=upload_body(client)).json()["operation_id"]
    alive = client.post("/uploads", json=upload_body(client, name="другое.jpg")).json()
    past = datetime.now(UTC) - timedelta(seconds=1)
    wrapper.operations[expired]["deadline"] = past.isoformat()

    run(celery(wrapper, settings, owner), "handle_expired")

    assert wrapper.operations[expired]["state"] == "rolled_back"
    assert wrapper.operations[alive["operation_id"]]["state"] == "created"
    assert set(wrapper.reservations.values()) == {alive["operation_id"]}
    assert set(wrapper.locks.values()) == {alive["operation_id"]}
    assert expired not in wrapper.tokens
    assert producer.messages == []


def uploading(wrapper: FakeWrapper, *, received: bool, in_state_for: float = 0) -> dict:
    """Загрузка в «загружается», о результате передачи которой обертка не сообщила. `received` —
    файл принят целиком и лежит во временном хранилище."""
    operation = upload_in(wrapper, "uploading", in_state_for=in_state_for)
    operation["deadline"] = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    wrapper.steps[operation["id"]] = []
    if received:
        wrapper.files[operation["params"]["temp_path"]] = b"jpg"
    return operation


def test_received_upload_is_continued_when_the_transfer_result_did_not_arrive(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    waited = settings.owner_action_delay + 1
    lost = uploading(wrapper, received=True, in_state_for=waited)
    recent = uploading(wrapper, received=True)
    in_transfer = uploading(wrapper, received=False, in_state_for=waited)
    app = celery(wrapper, settings, owner)
    picked_up = OPERATIONS_PICKED_UP.labels("uploading")._value.get()

    run(app, "act_for_lost_results")
    run(app, "act_for_lost_results")

    assert [lost["state"], recent["state"], in_transfer["state"]] == [
        "processing",
        "uploading",
        "uploading",
    ]
    [step] = wrapper.steps[lost["id"]]
    assert step["data"] == {
        "type": "transfer_result",
        "action": "upload",
        "result": "completed",
        "reason": None,
    }
    assert jobs(producer, settings) == [
        {"format_version": 1, "operation_id": lost["id"], "state": "processing"}
    ]
    assert OPERATIONS_PICKED_UP.labels("uploading")._value.get() == picked_up + 1


def test_late_transfer_result_after_the_periodic_task_changes_nothing(
    client: TestClient,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
    owner: OwnerActions,
):
    operation = uploading(wrapper, received=True, in_state_for=settings.owner_action_delay + 1)
    run(celery(wrapper, settings, owner), "act_for_lost_results")

    late = {"action": "upload", "result": "completed"}
    response = client.post(f"/transfers/{operation['id']}/result", json=late)

    assert response.status_code == 204
    assert operation["state"] == "processing"
    assert len(wrapper.steps[operation["id"]]) == len(jobs(producer, settings)) == 1


@pytest.mark.parametrize("recorded", [False, True], ids=["no_step", "step_recorded"])
def test_upload_expired_in_uploading_is_continued_if_its_file_is_received(
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
    owner: OwnerActions,
    recorded: bool,
):
    operation = uploading(wrapper, received=True)
    operation["deadline"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    if recorded:
        # Сервис упал между записью шага результата и переводом.
        data = {"type": "transfer_result", "result": "completed"}
        wrapper.steps[operation["id"]] = [{"id": str(uuid.uuid4()), "number": 1, "data": data}]

    run(celery(wrapper, settings, owner), "handle_expired")

    assert operation["state"] == "processing"
    assert len(wrapper.steps[operation["id"]]) == 1
    assert jobs(producer, settings) == [
        {"format_version": 1, "operation_id": operation["id"], "state": "processing"}
    ]


def test_upload_expired_in_uploading_without_its_file_is_rolled_back(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    operation = uploading(wrapper, received=False)
    operation["deadline"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()

    run(celery(wrapper, settings, owner), "handle_expired")

    assert operation["state"] == "rolled_back"
    assert wrapper.reservations == {} and wrapper.locks == {}
    assert producer.messages == []


def test_owner_action_is_taken_by_the_periodic_task_when_the_result_did_not_arrive(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    late = upload_in(wrapper, "processed", in_state_for=settings.owner_action_delay + 1)
    recent = upload_in(wrapper, "steps_rolled_back", in_state_for=1)
    picked_up = OPERATIONS_PICKED_UP.labels("processed")._value.get()

    run(celery(wrapper, settings, owner), "act_for_lost_results")

    assert late["state"] == "completed"
    assert [topic for topic, _, _ in producer.messages] == [
        settings.events_topic,
        settings.jobs_topic,
    ]
    assert recent["state"] == "steps_rolled_back"
    assert OPERATIONS_PICKED_UP.labels("processed")._value.get() == picked_up + 1


def test_result_handler_and_periodic_task_at_the_same_time_act_once(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    operation = upload_in(wrapper, "processed", in_state_for=settings.owner_action_delay + 1)
    app = celery(wrapper, settings, owner)
    results = result_consumer(wrapper, producer, settings)
    # Задача прочитала операцию, и тут же пришел результат.
    stale_copy = wrapper_client(wrapper).get_operation(operation["id"])

    assert results.handle(result(operation)) is True
    owner.act(stale_copy)
    run(app, "act_for_lost_results")

    assert operation["state"] == "completed"
    # Опоздавший успевает повторить событие, это допустимо; переход и задание — одни.
    assert len(jobs(producer, settings)) == 1


def test_job_without_a_result_is_resent_with_a_growing_interval_up_to_the_maximum(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    operation = upload_in(wrapper, "processing", in_state_for=settings.job_result_timeout + 1)
    fresh = upload_in(wrapper, "processing", in_state_for=1)
    app = celery(wrapper, settings, owner)
    resent = JOBS_RESENT.labels("processing")._value.get()

    delays = []
    for _ in range(7):
        run(app, "resend_jobs")
        next_attempt = datetime.fromisoformat(operation["next_attempt_at"])
        delays.append(round((next_attempt - datetime.now(UTC)).total_seconds() / 10) * 10)
        # Время следующей попытки наступило.
        operation["next_attempt_at"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()

    assert delays == [30, 60, 120, 240, 480, 600, 600]
    assert operation["resends"] == 7
    assert jobs(producer, settings) == 7 * [
        {"format_version": 1, "operation_id": operation["id"], "state": "processing"}
    ]
    assert fresh["resends"] == 0
    assert JOBS_RESENT.labels("processing")._value.get() == resent + 7
    assert JOBS_STUCK._value.get() == 1


def test_job_is_resent_after_an_outage_of_any_length(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    operation = upload_in(wrapper, "processing", in_state_for=settings.job_result_timeout + 1)
    # Столько повторов набирается за неделю недоступности хранилища.
    operation["resends"] = 1000

    run(celery(wrapper, settings, owner), "resend_jobs")

    assert len(jobs(producer, settings)) == 1
    assert operation["resends"] == 1001
    next_attempt = datetime.fromisoformat(operation["next_attempt_at"]) - datetime.now(UTC)
    assert next_attempt <= timedelta(seconds=settings.resend_max_delay)


def test_rollback_attempts_stopped_by_unavailable_storage_are_not_counted(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    # Сервис обработки прекращает такую попытку без результата: повторяет ее только задача.
    operation = upload_in(wrapper, "rolling_back", in_state_for=settings.job_result_timeout + 1)
    app = celery(wrapper, settings, owner)

    for _ in range(settings.max_rollback_attempts + 1):
        run(app, "resend_jobs")
        operation["next_attempt_at"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()

    assert operation["state"] == "rolling_back"
    assert operation["attempts"] == 0
    assert len(jobs(producer, settings)) == settings.max_rollback_attempts + 1


def test_rollback_without_worker_steps_left_by_a_crash_is_finished_without_a_job(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    operation = upload_in(wrapper, "rolling_back", in_state_for=settings.job_result_timeout + 1)
    wrapper.steps[operation["id"]][0]["data"]["result"] = "aborted"

    run(celery(wrapper, settings, owner), "resend_jobs")

    assert operation["state"] == "rolled_back"
    assert wrapper.reservations == {} and wrapper.locks == {}
    assert producer.messages == []


def test_job_not_accepted_by_kafka_is_sent_by_the_resend_task(
    client: TestClient,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    settings: Settings,
    owner: OwnerActions,
):
    response = client.post("/uploads", json=upload_body(client))
    operation_id, token = response.json()["operation_id"], response.json()["upload_token"]
    client.put("/ext-authz/transfers/upload", headers={"X-Transfer-Token": token})
    producer.down = True
    client.post(
        f"/transfers/{operation_id}/result", json={"action": "upload", "result": "completed"}
    )
    producer.down = False
    operation = wrapper.operations[operation_id]
    assert operation["state"] == "processing" and producer.messages == []
    changed = datetime.now(UTC) - timedelta(seconds=settings.job_result_timeout + 1)
    operation["state_changed_at"] = changed.isoformat()

    run(celery(wrapper, settings, owner), "resend_jobs")

    assert jobs(producer, settings) == [
        {"format_version": 1, "operation_id": operation_id, "state": "processing"}
    ]


def test_trash_cleaning_is_repeated_until_confirmed(
    wrapper: FakeWrapper, producer: RecordingProducer, settings: Settings, owner: OwnerActions
):
    operation = upload_in(wrapper, "completed", in_state_for=settings.job_result_timeout + 1)
    cleaned = upload_in(wrapper, "completed", in_state_for=settings.job_result_timeout + 1)
    cleaned["trash_cleaned"] = True
    app = celery(wrapper, settings, owner)
    cleaning = {"format_version": 1, "operation_id": operation["id"], "state": "completed"}

    run(app, "resend_jobs")
    assert TRASH_UNCLEANED._value.get() == 1
    operation["next_attempt_at"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    run(app, "resend_jobs")
    assert jobs(producer, settings) == [cleaning, cleaning]

    assert result_consumer(wrapper, producer, settings).handle(result(operation)) is True
    operation["next_attempt_at"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    run(app, "resend_jobs")

    assert jobs(producer, settings) == [cleaning, cleaning]
    assert TRASH_UNCLEANED._value.get() == 0


def test_failure_on_one_operation_does_not_stop_the_others(
    wrapper: FakeWrapper,
    settings: Settings,
    owner: OwnerActions,
    monkeypatch: pytest.MonkeyPatch,
):
    broken = upload_in(wrapper, "processed", in_state_for=settings.owner_action_delay + 2)
    healthy = upload_in(wrapper, "processed", in_state_for=settings.owner_action_delay + 1)
    act = owner.act

    def act_or_fail(operation):
        if str(operation.id) == broken["id"]:
            raise RuntimeError("broken operation")
        act(operation)

    monkeypatch.setattr(owner, "act", act_or_fail)

    run(celery(wrapper, settings, owner), "act_for_lost_results")

    assert broken["state"] == "processed"
    assert healthy["state"] == "completed"


def test_reads_left_in_created_past_the_deadline_end_failed(
    wrapper: FakeWrapper, settings: Settings, owner: OwnerActions
):
    past = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    future = (datetime.now(UTC) + timedelta(seconds=60)).isoformat()
    query, listing, alive = (upload_in(wrapper, "created") for _ in range(3))
    query |= {"type": "metadata_query", "deadline": past}
    listing |= {"type": "source_listing", "deadline": past}
    alive |= {"type": "metadata_query", "deadline": future}

    run(celery(wrapper, settings, owner), "handle_expired")

    assert (query["state"], listing["state"], alive["state"]) == ("failed", "failed", "created")


def test_download_past_the_token_ttl_ends_completed_and_shows_the_transferred_files(
    client: TestClient, wrapper: FakeWrapper, settings: Settings, owner: OwnerActions
):
    transferred, missed = stored(wrapper, "a.jpg"), stored(wrapper, "b.jpg")
    answer = create_download(client, transferred, missed)
    operation = wrapper.operations[answer["operation_id"]]
    body = {"action": "download", "result": "completed", "file_id": transferred}
    client.post(f"/transfers/{operation['id']}/result", json=body)
    operation["deadline"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()

    run(celery(wrapper, settings, owner), "handle_expired")

    assert operation["state"] == "completed"
    assert operation["id"] not in wrapper.tokens
    [step] = wrapper.steps[operation["id"]]
    assert (step["data"]["file_id"], step["data"]["result"]) == (transferred, "completed")


def test_rejected_download_left_in_created_ends_failed_past_the_token_ttl(
    wrapper: FakeWrapper, settings: Settings, owner: OwnerActions
):
    handle = wrapper.handle

    def refuse_transition(request):
        if request.url.path.endswith("/transition"):
            return httpx.Response(503, json={"code": "storage_unavailable"})
        return handle(request)

    wrapper.handle = refuse_transition
    with build_client(wrapper, settings) as client:
        response = client.post("/downloads", json={"file_ids": [str(uuid.uuid4())]})
    wrapper.handle = handle
    operation = wrapper.operations[response.json()["operation_id"]]
    assert operation["state"] == "created"
    operation["deadline"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()

    run(celery(wrapper, settings, owner), "handle_expired")

    assert operation["state"] == "failed"
