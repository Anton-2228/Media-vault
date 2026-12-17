"""Задание обработки загрузки: шаги, их идемпотентность и правила 4а, 4б, 5."""

import json
import random
import threading
import time
import uuid
from datetime import timedelta

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    CONTENT,
    RESULTS_TOPIC,
    RecordingProducer,
    add_upload,
    build_runner,
    run,
    snapshot,
)
from fake_wrapper import FakeWrapper

from processing.jobs import JobRunner, Outcome
from processing.metrics import LOST_FILES

TARGET = "file_storage/telegram/чат/фото.jpg"
JSON_PATH = "metadata/telegram/чат/фото.jpg.json"
AT = "2026-12-14T10:00:05+00:00"


def test_upload_is_moved_described_and_indexed(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)
    file_id = wrapper.operations[operation_id]["params"]["file_id"]

    assert run(runner, operation_id) == Outcome.PROCESSED

    assert set(wrapper.files) == {TARGET, JSON_PATH}
    assert wrapper.files[TARGET] == CONTENT
    client = {"client_id": CLIENT_ID, "client_name": CLIENT_NAME}
    assert json.loads(wrapper.files[JSON_PATH]) == {
        "system": {
            "file_id": file_id,
            "name": "фото.jpg",
            "extension": "jpg",
            "size": len(CONTENT),
            "sha256": wrapper.operations[operation_id]["params"]["sha256"],
            "source": ["telegram", "чат"],
            "added_at": AT,
            "added_by": client,
            "history": [
                {"operation_id": operation_id, "change_type": "added", **client, "changed_at": AT}
            ],
            "custom_authorship": {
                CLIENT_ID: {
                    "client_name": CLIENT_NAME,
                    "keys": {
                        "caption": {"added_at": AT, "modified_at": AT},
                        "tags": {"added_at": AT, "modified_at": AT},
                    },
                }
            },
        },
        "custom": {CLIENT_ID: {"caption": "привет", "tags": ["a"]}},
    }
    assert wrapper.index[file_id] == {
        "file_id": file_id,
        "source": "telegram/чат",
        "name": "фото.jpg",
        "extension": "jpg",
        "file_path": TARGET,
        "metadata_path": JSON_PATH,
        "size": len(CONTENT),
        "sha256": wrapper.operations[operation_id]["params"]["sha256"],
        "added_by": CLIENT_ID,
        "modified_by": CLIENT_ID,
        "added_at": AT,
        "modified_at": AT,
    }
    assert wrapper.history[file_id] == [
        {
            "operation_id": operation_id,
            "change_type": "added",
            "client_id": CLIENT_ID,
            "changed_at": AT,
        }
    ]
    assert [step["data"]["type"] for step in wrapper.steps[operation_id]] == [
        "transfer_result",
        "move",
        "write_json",
        "index_entry",
    ]
    assert wrapper.operations[operation_id]["state"] == "processed"
    assert producer.messages == [
        (
            RESULTS_TOPIC,
            uuid.UUID(operation_id),
            {"format_version": 1, "operation_id": operation_id, "state": "processed"},
        )
    ]


def test_upload_without_custom_metadata_has_no_namespace(wrapper: FakeWrapper, runner: JobRunner):
    operation_id = add_upload(wrapper, metadata={})

    assert run(runner, operation_id) == Outcome.PROCESSED

    content = json.loads(wrapper.files[JSON_PATH])
    assert content["custom"] == {}
    assert content["system"]["custom_authorship"] == {}


def reference(operation_id: str, file_id: str) -> tuple[dict, int]:
    """Состояние после задания без сбоев и число запросов к обертке."""
    wrapper = FakeWrapper()
    add_upload(wrapper, operation_id=operation_id, file_id=file_id)
    assert run(build_runner(wrapper, RecordingProducer()), operation_id) == Outcome.PROCESSED
    return snapshot(wrapper, operation_id), len(wrapper.requests)


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_job_interrupted_anywhere_finishes_with_the_same_result(lose_response: bool):
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())
    expected, requests = reference(operation_id, file_id)

    # Сбой на каждом запросе по очереди: между проверкой и действием, между действием и
    # записью шага, на самой записи, на переходе.
    for failing in range(requests):
        wrapper, producer = FakeWrapper(), RecordingProducer()
        add_upload(wrapper, operation_id=operation_id, file_id=file_id)
        wrapper.fail_at, wrapper.lose_response = failing, lose_response
        runner = build_runner(wrapper, producer)

        assert run(runner, operation_id) == Outcome.STORAGE_UNAVAILABLE
        assert producer.messages == []

        wrapper.fail_at = None
        again = run(runner, operation_id)
        assert snapshot(wrapper, operation_id) == expected, failing
        if again == Outcome.STALE:
            # Переход прошел, а ответ потерялся: результат отправит периодическая задача
            # сервиса доступа, повторное задание его не шлет.
            assert lose_response and producer.messages == []
        else:
            assert again == Outcome.PROCESSED
            assert len(producer.messages) == 1


def test_target_taken_and_source_empty_means_moved(wrapper: FakeWrapper, runner: JobRunner):
    operation_id = add_upload(wrapper)
    wrapper.files[TARGET] = wrapper.files.pop(f"temp/{operation_id}/фото.jpg")

    assert run(runner, operation_id) == Outcome.PROCESSED
    assert wrapper.files[TARGET] == CONTENT


def test_same_file_on_both_paths_removes_the_source(wrapper: FakeWrapper, runner: JobRunner):
    operation_id = add_upload(wrapper)
    wrapper.files[TARGET] = CONTENT

    assert run(runner, operation_id) == Outcome.PROCESSED
    assert set(wrapper.files) == {TARGET, JSON_PATH}


@pytest.mark.parametrize("target", [b"other bytes", b"jpeg bytez"], ids=["size", "hash"])
def test_different_files_on_both_paths_is_a_step_error(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer, target: bytes
):
    operation_id = add_upload(wrapper)
    wrapper.files[TARGET] = target

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED
    # Чужой файл не тронут, загруженный остался во временном хранилище до отката.
    assert wrapper.files[TARGET] == target
    assert wrapper.files[f"temp/{operation_id}/фото.jpg"] == CONTENT
    assert wrapper.operations[operation_id]["state"] == "processing_failed"
    assert [message["state"] for _, _, message in producer.messages] == ["processing_failed"]


@pytest.mark.parametrize(
    ("blocker", "done"),
    [("file_storage/telegram/чат", []), ("metadata/telegram/чат", ["move"])],
    ids=["file", "json"],
)
def test_file_in_place_of_the_source_directory_is_a_step_error_and_is_rolled_back(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer, blocker: str, done: list
):
    operation_id = add_upload(wrapper)
    wrapper.files[blocker] = b"other file"

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED
    assert [step["data"]["type"] for step in wrapper.steps[operation_id][1:]] == done
    assert [message["state"] for _, _, message in producer.messages] == ["processing_failed"]

    wrapper.operations[operation_id]["state"] = "rolling_back"
    assert run(runner, operation_id, "rolling_back") == Outcome.STEPS_ROLLED_BACK
    assert wrapper.files == {blocker: b"other file"}


def test_both_paths_empty_is_a_lost_file(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)
    del wrapper.files[f"temp/{operation_id}/фото.jpg"]
    lost = LOST_FILES._value.get()

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED
    assert LOST_FILES._value.get() == lost + 1
    assert wrapper.operations[operation_id]["state"] == "processing_failed"
    assert [message["state"] for _, _, message in producer.messages] == ["processing_failed"]


def test_job_over_max_duration_is_a_step_error(wrapper: FakeWrapper, producer: RecordingProducer):
    operation_id = add_upload(wrapper)

    outcome = run(build_runner(wrapper, producer, max_duration=timedelta(0)), operation_id)

    assert outcome == Outcome.PROCESSING_FAILED
    assert wrapper.operations[operation_id]["state"] == "processing_failed"


def test_stale_job_is_not_executed(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)
    wrapper.operations[operation_id]["state"] = "processed"

    assert run(runner, operation_id) == Outcome.STALE
    assert wrapper.requests == [("GET", f"/operations/{operation_id}")]
    assert producer.messages == []


def test_refused_step_record_stops_the_job(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)

    def other_executor_records_step(method: str, path: str) -> None:
        if path.endswith("/files/delete-directory"):
            wrapper.steps[operation_id].append(
                {"id": str(uuid.uuid4()), "number": 2, "data": {"type": "move"}}
            )

    wrapper.after = other_executor_records_step

    assert run(runner, operation_id) == Outcome.STEP_REFUSED
    assert len(wrapper.steps[operation_id]) == 2
    assert wrapper.operations[operation_id]["state"] == "processing"
    assert producer.messages == []


def test_unavailable_storage_leaves_the_operation_and_the_next_job_completes(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)
    wrapper.unavailable = True

    assert run(runner, operation_id) == Outcome.STORAGE_UNAVAILABLE
    assert wrapper.operations[operation_id]["state"] == "processing"
    assert len(wrapper.steps[operation_id]) == 1
    assert producer.messages == []

    wrapper.unavailable = False
    assert run(runner, operation_id) == Outcome.PROCESSED
    assert len(producer.messages) == 1


def test_revoked_partition_interrupts_the_job_before_recording(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)
    cancelled = threading.Event()

    def revoke_after_move(method: str, path: str) -> None:
        if path.endswith("/files/move"):
            cancelled.set()

    wrapper.after = revoke_after_move

    assert runner.run(uuid.UUID(operation_id), "processing", cancelled) == Outcome.REVOKED
    # Перемещение выполнено, но шаг не записан, перехода и результата нет.
    assert wrapper.files[TARGET] == CONTENT
    assert len(wrapper.steps[operation_id]) == 1
    assert wrapper.operations[operation_id]["state"] == "processing"
    assert producer.messages == []

    wrapper.after = None
    assert run(runner, operation_id) == Outcome.PROCESSED


def test_two_instances_with_one_job_give_one_set_of_steps_and_one_result():
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())
    expected, _ = reference(operation_id, file_id)

    for _ in range(30):
        wrapper, producer = FakeWrapper(), RecordingProducer()
        add_upload(wrapper, operation_id=operation_id, file_id=file_id)
        # Без паузы между запросами один экземпляр успевает все задание до второго.
        wrapper.after = lambda method, path: time.sleep(random.uniform(0, 0.002))
        runners = [build_runner(wrapper, producer) for _ in range(2)]
        start = threading.Barrier(2)
        outcomes = []

        def execute(runner: JobRunner, start: threading.Barrier, outcomes: list) -> None:
            start.wait()
            outcomes.append(run(runner, operation_id))

        threads = [
            threading.Thread(target=execute, args=(runner, start, outcomes)) for runner in runners
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert snapshot(wrapper, operation_id) == expected
        assert len(producer.messages) == 1
        assert sorted(outcomes)[0] == Outcome.PROCESSED
        assert sorted(outcomes)[1] in (Outcome.STEP_REFUSED, Outcome.STALE)
