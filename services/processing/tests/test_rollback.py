"""Задания отката и очистки корзины."""

import uuid

import pytest
from conftest import (
    RecordingProducer,
    add_upload,
    build_runner,
    run,
    snapshot,
)
from fake_wrapper import FakeWrapper

from processing.jobs import JobRunner, Outcome

TARGET = "file_storage/telegram/чат/фото.jpg"


def processed_then_rolling_back(wrapper: FakeWrapper, **upload) -> str:
    """Загрузка со всеми шагами сервиса обработки, которую сервис доступа решил откатить.

    Из «обработана» отката нет, но заглушка графа переходов не проверяет: так у операции все
    три шага, которые откат должен отменить.
    """
    operation_id = add_upload(wrapper, **upload)
    assert run(build_runner(wrapper, RecordingProducer()), operation_id) == Outcome.PROCESSED
    operation = wrapper.operations[operation_id]
    operation["state"], operation["version"] = "rolling_back", operation["version"] + 1
    return operation_id


def test_rollback_undoes_steps_in_reverse_order(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = processed_then_rolling_back(wrapper)

    assert run(runner, operation_id, "rolling_back") == Outcome.STEPS_ROLLED_BACK

    # Ни файла, ни json, ни временной директории, ни индексной записи с историей.
    assert wrapper.files == {}
    assert wrapper.index == {}
    assert wrapper.history == {}
    assert [step["data"] for step in wrapper.steps[operation_id][4:]] == [
        {"type": "undo", "step": 4},
        {"type": "undo", "step": 3},
        {"type": "undo", "step": 2},
        {"type": "undo", "step": 1},
    ]
    assert wrapper.operations[operation_id]["state"] == "steps_rolled_back"
    assert [message["state"] for _, _, message in producer.messages] == ["steps_rolled_back"]


def test_rollback_of_a_transfer_deletes_the_temporary_file(wrapper: FakeWrapper, runner: JobRunner):
    operation_id = add_upload(wrapper)
    wrapper.operations[operation_id]["state"] = "rolling_back"

    assert run(runner, operation_id, "rolling_back") == Outcome.STEPS_ROLLED_BACK
    assert wrapper.files == {}


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_rollback_interrupted_anywhere_finishes_with_the_same_result(lose_response: bool):
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())

    def prepared() -> FakeWrapper:
        wrapper = FakeWrapper()
        processed_then_rolling_back(wrapper, operation_id=operation_id, file_id=file_id)
        wrapper.requests.clear()
        return wrapper

    wrapper = prepared()
    assert run(build_runner(wrapper, RecordingProducer()), operation_id, "rolling_back") == (
        Outcome.STEPS_ROLLED_BACK
    )
    expected, requests = snapshot(wrapper, operation_id), len(wrapper.requests)

    for failing in range(requests):
        wrapper, producer = prepared(), RecordingProducer()
        wrapper.fail_at, wrapper.lose_response = failing, lose_response
        runner = build_runner(wrapper, producer)

        assert run(runner, operation_id, "rolling_back") == Outcome.STORAGE_UNAVAILABLE
        assert producer.messages == []

        wrapper.fail_at = None
        again = run(runner, operation_id, "rolling_back")
        assert snapshot(wrapper, operation_id) == expected, failing
        assert again in (Outcome.STEPS_ROLLED_BACK, Outcome.STALE)


def test_repeated_rollback_is_not_an_error(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = processed_then_rolling_back(wrapper)
    assert run(runner, operation_id, "rolling_back") == Outcome.STEPS_ROLLED_BACK
    before = snapshot(wrapper, operation_id)

    assert run(runner, operation_id, "rolling_back") == Outcome.STALE
    assert snapshot(wrapper, operation_id) == before
    assert len(producer.messages) == 1


def test_failed_rollback_leaves_the_operation_rolling_back(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = processed_then_rolling_back(wrapper)
    # Файл пропал и из конечного пути, и из временного: вернуть его некуда.
    del wrapper.files[TARGET]

    assert run(runner, operation_id, "rolling_back") == Outcome.ROLLBACK_FAILED
    # Индексная запись и json отменены, перемещение — нет.
    assert [step["data"] for step in wrapper.steps[operation_id][4:]] == [
        {"type": "undo", "step": 4},
        {"type": "undo", "step": 3},
    ]
    assert wrapper.operations[operation_id]["state"] == "rolling_back"
    assert [message["state"] for _, _, message in producer.messages] == ["rolling_back"]


def test_storage_refusal_during_a_rollback_is_a_failed_attempt(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = processed_then_rolling_back(wrapper)
    # Вернуть файл во временное хранилище нельзя: на месте директории операции лежит файл.
    wrapper.files[f"temp/{operation_id}"] = b"other file"

    assert run(runner, operation_id, "rolling_back") == Outcome.ROLLBACK_FAILED
    assert wrapper.operations[operation_id]["state"] == "rolling_back"
    assert wrapper.files[TARGET]
    assert [message["state"] for _, _, message in producer.messages] == ["rolling_back"]


def test_trash_is_cleaned_for_a_completed_operation(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)
    wrapper.operations[operation_id]["state"] = "completed"
    trash = f"trash/{operation_id}/file_storage/telegram/чат/фото.jpg"
    wrapper.files = {trash: b"old", TARGET: b"new"}

    assert run(runner, operation_id, "completed") == Outcome.TRASH_CLEANED
    assert wrapper.files == {TARGET: b"new"}
    assert [message["state"] for _, _, message in producer.messages] == ["completed"]


def test_trash_job_for_an_operation_not_completed_is_stale(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_upload(wrapper)

    assert run(runner, operation_id, "completed") == Outcome.STALE
    assert producer.messages == []
