"""Задание изменения метаинформации: прежний json в корзину, новый json, индексная запись;
повтор после прерывания и откат после каждого шага."""

import json
import uuid

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    RESULTS_TOPIC,
    RecordingProducer,
    add_upload,
    build_runner,
    run,
    snapshot,
)
from fake_wrapper import FakeWrapper

from processing.jobs import JobRunner, Outcome

TARGET = "file_storage/telegram/чат/фото.jpg"
JSON_PATH = "metadata/telegram/чат/фото.jpg.json"
ADDED = "2026-12-14T10:00:05+00:00"
CHANGED = "2026-12-15T09:30:00+00:00"


def add_change(
    wrapper: FakeWrapper, *, operation_id: str | None = None, file_id: str | None = None
) -> str:
    """Загруженный файл и операция изменения его метаинформации в том виде, в каком ее
    оставляет сервис доступа: «в обработке», шагов нет. Запросы подготовки забыты."""
    file_id = file_id or str(uuid.uuid4())
    # Id загрузки выводится из id файла: подготовка с теми же id дает тот же файл.
    upload_id = add_upload(
        wrapper, operation_id=str(uuid.uuid5(uuid.UUID(file_id), "upload")), file_id=file_id
    )
    assert run(build_runner(wrapper, RecordingProducer()), upload_id) == Outcome.PROCESSED
    operation_id = operation_id or str(uuid.uuid4())
    wrapper.operations[operation_id] = {
        "id": operation_id,
        "type": "metadata_change",
        "state": "processing",
        "version": 2,
        "params": {
            "file_id": file_id,
            "update": {"caption": "пока", "rating": 5},
            "delete": ["tags"],
        },
        "client_id": CLIENT_ID,
        "client_name": CLIENT_NAME,
        "deadline": "2026-12-15T09:30:30+00:00",
        "state_changed_at": CHANGED,
    }
    wrapper.steps[operation_id] = []
    wrapper.requests.clear()
    return operation_id


def knowledge_base(wrapper: FakeWrapper) -> dict:
    return {
        "files": dict(wrapper.files),
        "index": dict(wrapper.index),
        "history": dict(wrapper.history),
    }


def roll_back(wrapper: FakeWrapper, operation_id: str) -> Outcome:
    """Сервис доступа решил откатить: операция в «откатывается»."""
    operation = wrapper.operations[operation_id]
    operation["state"], operation["version"] = "rolling_back", operation["version"] + 1
    return run(build_runner(wrapper, RecordingProducer()), operation_id, "rolling_back")


def test_old_json_goes_to_trash_and_json_and_index_entry_change(
    wrapper: FakeWrapper, runner: JobRunner, producer: RecordingProducer
):
    operation_id = add_change(wrapper)
    file_id = wrapper.operations[operation_id]["params"]["file_id"]
    old_json, old_entry = wrapper.files[JSON_PATH], wrapper.index[file_id]
    trashed = f"trash/{operation_id}/{JSON_PATH}"

    assert run(runner, operation_id) == Outcome.PROCESSED

    assert set(wrapper.files) == {TARGET, JSON_PATH, trashed}
    assert wrapper.files[trashed] == old_json
    content = json.loads(wrapper.files[JSON_PATH])
    assert content["custom"] == {CLIENT_ID: {"caption": "пока", "rating": 5}}
    assert content["system"]["custom_authorship"][CLIENT_ID]["keys"] == {
        "caption": {"added_at": ADDED, "modified_at": CHANGED},
        "rating": {"added_at": CHANGED, "modified_at": CHANGED},
    }
    assert wrapper.index[file_id] == old_entry | {"modified_at": CHANGED}
    assert [(row["operation_id"], row["change_type"]) for row in wrapper.history[file_id]][1:] == [
        (operation_id, "metadata_changed")
    ]
    assert [step["data"] for step in wrapper.steps[operation_id]] == [
        {"type": "move", "source": JSON_PATH, "target": trashed},
        {"type": "write_json", "path": JSON_PATH},
        {"type": "index_entry", "action": "update", "file_id": file_id, "previous": trashed},
    ]
    assert wrapper.operations[operation_id]["state"] == "processed"
    assert producer.messages == [
        (
            RESULTS_TOPIC,
            uuid.UUID(operation_id),
            {"format_version": 1, "operation_id": operation_id, "state": "processed"},
        )
    ]


def test_file_missing_from_the_index_is_a_step_error(wrapper: FakeWrapper, runner: JobRunner):
    operation_id = add_change(wrapper)
    del wrapper.index[wrapper.operations[operation_id]["params"]["file_id"]]

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED
    assert wrapper.steps[operation_id] == []


def reference(operation_id: str, file_id: str) -> tuple[dict, list[tuple[str, str]]]:
    """Состояние после задания без сбоев и запросы к обертке."""
    wrapper = FakeWrapper()
    add_change(wrapper, operation_id=operation_id, file_id=file_id)
    assert run(build_runner(wrapper, RecordingProducer()), operation_id) == Outcome.PROCESSED
    return snapshot(wrapper, operation_id), list(wrapper.requests)


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_job_interrupted_anywhere_finishes_with_the_same_result(lose_response: bool):
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())
    expected, requests = reference(operation_id, file_id)

    for failing in range(len(requests)):
        wrapper, producer = FakeWrapper(), RecordingProducer()
        add_change(wrapper, operation_id=operation_id, file_id=file_id)
        wrapper.fail_at, wrapper.lose_response = failing, lose_response
        runner = build_runner(wrapper, producer)

        assert run(runner, operation_id) == Outcome.STORAGE_UNAVAILABLE

        wrapper.fail_at = None
        again = run(runner, operation_id)
        assert snapshot(wrapper, operation_id) == expected, failing
        assert again in (Outcome.PROCESSED, Outcome.STALE)


@pytest.mark.parametrize("recorded", [1, 2, 3])
def test_rollback_after_each_step_restores_json_and_index_entry(recorded: int):
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())
    _, requests = reference(operation_id, file_id)
    # Запросы, которыми записаны шаги: задание останавливается сразу после нужного.
    records = [
        number
        for number, (method, path) in enumerate(requests)
        if method == "POST" and path.endswith(("/steps", "/index-entries"))
    ]
    wrapper = FakeWrapper()
    add_change(wrapper, operation_id=operation_id, file_id=file_id)
    before = knowledge_base(wrapper)
    wrapper.fail_at = records[recorded - 1] + 1
    assert run(build_runner(wrapper, RecordingProducer()), operation_id) == (
        Outcome.STORAGE_UNAVAILABLE
    )
    assert len(wrapper.steps[operation_id]) == recorded
    wrapper.fail_at = None

    assert roll_back(wrapper, operation_id) == Outcome.STEPS_ROLLED_BACK

    # Json побайтно прежний, корзина пуста, индексная запись и история прежние.
    assert knowledge_base(wrapper) == before
    assert [step["data"] for step in wrapper.steps[operation_id][recorded:]] == [
        {"type": "undo", "step": number} for number in range(recorded, 0, -1)
    ]


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_rollback_interrupted_anywhere_finishes_with_the_same_result(lose_response: bool):
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())

    def processed() -> tuple[FakeWrapper, dict]:
        wrapper = FakeWrapper()
        add_change(wrapper, operation_id=operation_id, file_id=file_id)
        before = knowledge_base(wrapper)
        assert run(build_runner(wrapper, RecordingProducer()), operation_id) == Outcome.PROCESSED
        operation = wrapper.operations[operation_id]
        operation["state"], operation["version"] = "rolling_back", operation["version"] + 1
        wrapper.requests.clear()
        return wrapper, before

    wrapper, before = processed()
    assert run(build_runner(wrapper, RecordingProducer()), operation_id, "rolling_back") == (
        Outcome.STEPS_ROLLED_BACK
    )
    requests = len(wrapper.requests)

    for failing in range(requests):
        wrapper, _ = processed()
        wrapper.fail_at, wrapper.lose_response = failing, lose_response
        runner = build_runner(wrapper, RecordingProducer())

        assert run(runner, operation_id, "rolling_back") == Outcome.STORAGE_UNAVAILABLE

        wrapper.fail_at = None
        # Повтор отката, в том числе уже откаченной операции, не ошибка.
        again = run(runner, operation_id, "rolling_back")
        assert again in (Outcome.STEPS_ROLLED_BACK, Outcome.STALE), failing
        assert knowledge_base(wrapper) == before, failing


def test_json_without_a_field_fails_after_writing_and_rolls_back_bytewise(
    wrapper: FakeWrapper, runner: JobRunner
):
    """Json не той формы: новый json из него выводится, а индексная запись — нет."""
    operation_id = add_change(wrapper)
    content = json.loads(wrapper.files[JSON_PATH])
    del content["system"]["extension"]
    wrapper.files[JSON_PATH] = json.dumps(content, ensure_ascii=False).encode()
    before = knowledge_base(wrapper)

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED
    assert [step["data"]["type"] for step in wrapper.steps[operation_id]] == ["move", "write_json"]

    assert roll_back(wrapper, operation_id) == Outcome.STEPS_ROLLED_BACK
    assert knowledge_base(wrapper) == before


def test_unreadable_json_fails_and_rolls_back_bytewise(wrapper: FakeWrapper, runner: JobRunner):
    operation_id = add_change(wrapper)
    wrapper.files[JSON_PATH] = b"not json"

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED
    assert [step["data"]["type"] for step in wrapper.steps[operation_id]] == ["move"]

    assert roll_back(wrapper, operation_id) == Outcome.STEPS_ROLLED_BACK
    assert wrapper.files[JSON_PATH] == b"not json"
    assert not any(path.startswith("trash/") for path in wrapper.files)
