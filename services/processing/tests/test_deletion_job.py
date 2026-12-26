"""Задание удаления: файл, json и индексная запись каждого файла списка по очереди; повтор после
прерывания, остановка на первой ошибке и откат после каждого шага."""

import json
import uuid

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    CONTENT,
    RecordingProducer,
    build_runner,
    run,
    snapshot,
)
from fake_wrapper import FakeWrapper
from test_metadata_change_job import knowledge_base, roll_back

from processing.jobs import JobRunner, Outcome
from processing.metadata import index_entry

IDS = [str(uuid.UUID(int=number)) for number in (1, 2, 3)]
OPERATION_ID = str(uuid.UUID(int=100))


def paths(number: int) -> tuple[str, str]:
    return f"file_storage/чат/{number}.jpg", f"metadata/чат/{number}.jpg.json"


def add_deletion(wrapper: FakeWrapper) -> str:
    """Три файла с историей из двух записей и операция их удаления в том виде, в каком ее
    оставляет сервис доступа: «в обработке», шагов нет."""
    for number, file_id in enumerate(IDS):
        file, metadata = paths(number)
        history = [
            {
                "operation_id": str(uuid.UUID(int=10 * number + row)),
                "change_type": change_type,
                "client_id": CLIENT_ID,
                "client_name": CLIENT_NAME,
                "changed_at": f"2026-12-14T10:0{row}:00+00:00",
            }
            for row, change_type in enumerate(["added", "metadata_changed"])
        ]
        content = {
            "system": {
                "file_id": file_id,
                "name": f"{number}.jpg",
                "extension": "jpg",
                "size": len(CONTENT),
                "sha256": "ab" * 32,
                "source": ["чат"],
                "history": history,
            },
            "custom": {},
        }
        wrapper.files[file] = CONTENT + bytes([number])
        wrapper.files[metadata] = json.dumps(content, ensure_ascii=False).encode()
        wrapper.index[file_id], wrapper.history[file_id] = index_entry(content)
    wrapper.operations[OPERATION_ID] = {
        "id": OPERATION_ID,
        "type": "delete",
        "state": "processing",
        "version": 2,
        "params": {"file_ids": IDS},
        "client_id": CLIENT_ID,
        "client_name": CLIENT_NAME,
        "deadline": "2026-12-15T09:30:30+00:00",
        "state_changed_at": "2026-12-15T09:30:00+00:00",
    }
    wrapper.steps[OPERATION_ID] = []
    return OPERATION_ID


def steps_of(number: int) -> list[dict]:
    trash = f"trash/{OPERATION_ID}"
    file, metadata = paths(number)
    return [
        {"type": "move", "source": file, "target": f"{trash}/{file}"},
        {"type": "move", "source": metadata, "target": f"{trash}/{metadata}"},
        {
            "type": "index_entry",
            "action": "delete",
            "file_id": IDS[number],
            "previous": f"{trash}/{metadata}",
        },
    ]


def step_data(wrapper: FakeWrapper) -> list[dict]:
    return [step["data"] for step in wrapper.steps[OPERATION_ID]]


def reference() -> tuple[dict, list[tuple[str, str]]]:
    """Состояние после задания без сбоев и запросы к обертке."""
    wrapper = FakeWrapper()
    add_deletion(wrapper)
    assert run(build_runner(wrapper, RecordingProducer()), OPERATION_ID) == Outcome.PROCESSED
    return snapshot(wrapper, OPERATION_ID), list(wrapper.requests)


def test_every_file_goes_to_trash_and_out_of_the_index_then_trash_is_cleaned(
    wrapper: FakeWrapper, runner: JobRunner
):
    add_deletion(wrapper)
    before = dict(wrapper.files)

    assert run(runner, OPERATION_ID) == Outcome.PROCESSED

    assert wrapper.files == {f"trash/{OPERATION_ID}/{path}": raw for path, raw in before.items()}
    assert (wrapper.index, wrapper.history) == ({}, {})
    assert step_data(wrapper) == [*steps_of(0), *steps_of(1), *steps_of(2)]

    wrapper.operations[OPERATION_ID]["state"] = "completed"
    assert run(runner, OPERATION_ID, "completed") == Outcome.TRASH_CLEANED
    assert wrapper.files == {}


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_job_interrupted_anywhere_finishes_with_the_same_result(lose_response: bool):
    expected, requests = reference()

    for failing in range(len(requests)):
        wrapper = FakeWrapper()
        add_deletion(wrapper)
        wrapper.fail_at, wrapper.lose_response = failing, lose_response
        runner = build_runner(wrapper, RecordingProducer())
        assert run(runner, OPERATION_ID) == Outcome.STORAGE_UNAVAILABLE

        wrapper.fail_at = None
        assert run(runner, OPERATION_ID) in (Outcome.PROCESSED, Outcome.STALE)
        assert snapshot(wrapper, OPERATION_ID) == expected, failing


def test_rollback_after_each_step_restores_files_json_and_index_with_history():
    _, requests = reference()
    records = [
        number
        for number, (method, path) in enumerate(requests)
        if method == "POST" and path.endswith(("/steps", "/index-entries/delete"))
    ]
    assert len(records) == 9

    for recorded, request in enumerate(records, start=1):
        wrapper = FakeWrapper()
        add_deletion(wrapper)
        before = knowledge_base(wrapper)
        wrapper.fail_at = request + 1
        runner = build_runner(wrapper, RecordingProducer())
        assert run(runner, OPERATION_ID) == Outcome.STORAGE_UNAVAILABLE
        assert len(wrapper.steps[OPERATION_ID]) == recorded
        wrapper.fail_at = None

        assert roll_back(wrapper, OPERATION_ID) == Outcome.STEPS_ROLLED_BACK
        assert knowledge_base(wrapper) == before, recorded


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_rollback_interrupted_anywhere_restores_everything(lose_response: bool):
    def processed() -> tuple[FakeWrapper, dict]:
        wrapper = FakeWrapper()
        add_deletion(wrapper)
        before = knowledge_base(wrapper)
        assert run(build_runner(wrapper, RecordingProducer()), OPERATION_ID) == Outcome.PROCESSED
        wrapper.requests.clear()
        return wrapper, before

    wrapper, _ = processed()
    assert roll_back(wrapper, OPERATION_ID) == Outcome.STEPS_ROLLED_BACK
    requests = len(wrapper.requests)

    for failing in range(requests):
        wrapper, before = processed()
        wrapper.fail_at, wrapper.lose_response = failing, lose_response
        assert roll_back(wrapper, OPERATION_ID) == Outcome.STORAGE_UNAVAILABLE

        wrapper.fail_at = None
        again = run(build_runner(wrapper, RecordingProducer()), OPERATION_ID, "rolling_back")
        assert again in (Outcome.STEPS_ROLLED_BACK, Outcome.STALE), failing
        assert knowledge_base(wrapper) == before, failing


@pytest.mark.parametrize("problem", ["lost_file", "bad_json"])
def test_error_on_one_file_leaves_the_next_ones_alone_and_rolls_back(
    wrapper: FakeWrapper, runner: JobRunner, problem: str
):
    add_deletion(wrapper)
    file, metadata = paths(1)
    if problem == "lost_file":
        del wrapper.files[file]
        recorded = steps_of(0)
    else:
        # Из такого json откат не восстановил бы индексную запись: она не удаляется.
        wrapper.files[metadata] = b"not json"
        recorded = [*steps_of(0), *steps_of(1)[:2]]
    before = knowledge_base(wrapper)

    assert run(runner, OPERATION_ID) == Outcome.PROCESSING_FAILED

    assert wrapper.operations[OPERATION_ID]["state"] == "processing_failed"
    assert step_data(wrapper) == recorded
    assert set(paths(2)) <= set(wrapper.files)
    assert set(wrapper.index) == set(IDS[1:])

    assert roll_back(wrapper, OPERATION_ID) == Outcome.STEPS_ROLLED_BACK
    assert knowledge_base(wrapper) == before
