"""Задание подмены: прежние файл и json в корзину, новый файл на то же место, новый json,
индексная запись; повтор после прерывания, откат после каждого шага и очистка корзины."""

import hashlib
import json
import uuid

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    CONTENT,
    RecordingProducer,
    add_upload,
    build_runner,
    run,
    snapshot,
)
from fake_wrapper import FakeWrapper
from samples import image
from test_metadata_change_job import CHANGED, JSON_PATH, TARGET, knowledge_base, roll_back

from processing.jobs import JobRunner, Outcome

NEW_CONTENT = image("JPEG")
NEW_SHA256 = hashlib.sha256(NEW_CONTENT).hexdigest()
# Записи шагов сервиса обработки: перемещения файла и json в корзину, нового файла, json, индекс.
STEPS = 5


def add_replacement(
    wrapper: FakeWrapper,
    *,
    operation_id: str | None = None,
    file_id: str | None = None,
    content: bytes = NEW_CONTENT,
) -> tuple[str, dict]:
    """Загруженный файл и операция его подмены в том виде, в каком ее оставляет сервис доступа:
    «в обработке», шаг 1 — результат передачи, новый файл во временном хранилище. Второе
    значение — база знаний до передачи нового файла."""
    file_id = file_id or str(uuid.uuid4())
    upload_id = add_upload(
        wrapper, operation_id=str(uuid.uuid5(uuid.UUID(file_id), "upload")), file_id=file_id
    )
    assert run(build_runner(wrapper, RecordingProducer()), upload_id) == Outcome.PROCESSED
    before = knowledge_base(wrapper)
    operation_id = operation_id or str(uuid.uuid4())
    temp_path = f"temp/{operation_id}/фото.jpg"
    wrapper.operations[operation_id] = {
        "id": operation_id,
        "type": "replace",
        "state": "processing",
        "version": 3,
        "params": {
            "file_id": file_id,
            "extension": "jpg",
            "size": len(NEW_CONTENT),
            "sha256": NEW_SHA256,
            "metadata": {"caption": "пока"},
            "temp_path": temp_path,
        },
        "client_id": CLIENT_ID,
        "client_name": CLIENT_NAME,
        "deadline": "2026-12-15T09:40:00+00:00",
        "state_changed_at": CHANGED,
    }
    transfer = {"type": "transfer_result", "action": "upload", "result": "completed"}
    wrapper.steps[operation_id] = [
        {"id": str(uuid.uuid4()), "number": 1, "data": transfer | {"reason": None}}
    ]
    wrapper.files[temp_path] = content
    wrapper.requests.clear()
    return operation_id, before


def reference(operation_id: str, file_id: str) -> tuple[dict, list[tuple[str, str]]]:
    """Состояние после задания без сбоев и запросы к обертке."""
    wrapper = FakeWrapper()
    add_replacement(wrapper, operation_id=operation_id, file_id=file_id)
    assert run(build_runner(wrapper, RecordingProducer()), operation_id) == Outcome.PROCESSED
    return snapshot(wrapper, operation_id), list(wrapper.requests)


def test_new_file_takes_the_place_of_the_old_one_which_stays_in_trash_until_completion(
    wrapper: FakeWrapper, runner: JobRunner
):
    operation_id, before = add_replacement(wrapper)
    file_id = wrapper.operations[operation_id]["params"]["file_id"]
    trash = f"trash/{operation_id}"

    assert run(runner, operation_id) == Outcome.PROCESSED

    assert wrapper.files == {
        TARGET: NEW_CONTENT,
        JSON_PATH: wrapper.files[JSON_PATH],
        f"{trash}/{TARGET}": CONTENT,
        f"{trash}/{JSON_PATH}": before["files"][JSON_PATH],
    }
    content = json.loads(wrapper.files[JSON_PATH])
    assert (content["system"]["size"], content["system"]["sha256"]) == (
        len(NEW_CONTENT),
        NEW_SHA256,
    )
    assert content["custom"][CLIENT_ID] == {"caption": "пока", "tags": ["a"]}
    assert wrapper.index[file_id] == before["index"][file_id] | {
        "size": len(NEW_CONTENT),
        "sha256": NEW_SHA256,
        "modified_at": CHANGED,
    }
    assert [row["change_type"] for row in wrapper.history[file_id]] == ["added", "replaced"]
    assert [step["data"] for step in wrapper.steps[operation_id]][1:] == [
        {"type": "move", "source": TARGET, "target": f"{trash}/{TARGET}"},
        {"type": "move", "source": JSON_PATH, "target": f"{trash}/{JSON_PATH}"},
        {"type": "move", "source": f"temp/{operation_id}/фото.jpg", "target": TARGET},
        {"type": "write_json", "path": JSON_PATH},
        {
            "type": "index_entry",
            "action": "update",
            "file_id": file_id,
            "previous": f"{trash}/{JSON_PATH}",
        },
    ]

    wrapper.operations[operation_id]["state"] = "completed"
    assert run(runner, operation_id, "completed") == Outcome.TRASH_CLEANED
    assert set(wrapper.files) == {TARGET, JSON_PATH}


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_job_interrupted_anywhere_finishes_with_the_same_result(lose_response: bool):
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())
    expected, requests = reference(operation_id, file_id)

    for failing in range(len(requests)):
        wrapper = FakeWrapper()
        add_replacement(wrapper, operation_id=operation_id, file_id=file_id)
        wrapper.fail_at, wrapper.lose_response = failing, lose_response
        runner = build_runner(wrapper, RecordingProducer())

        assert run(runner, operation_id) == Outcome.STORAGE_UNAVAILABLE

        wrapper.fail_at = None
        again = run(runner, operation_id)
        assert snapshot(wrapper, operation_id) == expected, failing
        assert again in (Outcome.PROCESSED, Outcome.STALE)


@pytest.mark.parametrize("recorded", range(STEPS + 1))
def test_rollback_after_each_step_restores_file_json_and_index_entry(recorded: int):
    operation_id, file_id = str(uuid.uuid4()), str(uuid.uuid4())
    _, requests = reference(operation_id, file_id)
    # Запросы, которыми записаны шаги: задание останавливается сразу после нужного.
    records = [
        number
        for number, (method, path) in enumerate(requests)
        if method == "POST" and path.endswith(("/steps", "/index-entries"))
    ]
    assert len(records) == STEPS
    wrapper = FakeWrapper()
    _, before = add_replacement(wrapper, operation_id=operation_id, file_id=file_id)
    wrapper.fail_at = records[recorded - 1] + 1 if recorded else 0
    assert run(build_runner(wrapper, RecordingProducer()), operation_id) == (
        Outcome.STORAGE_UNAVAILABLE
    )
    assert len(wrapper.steps[operation_id]) == recorded + 1
    wrapper.fail_at = None

    assert roll_back(wrapper, operation_id) == Outcome.STEPS_ROLLED_BACK

    # Файл и json побайтно прежние, корзина и временное хранилище пусты, индекс прежний.
    assert knowledge_base(wrapper) == before


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_rollback_interrupted_anywhere_finishes_with_the_same_result(lose_response: bool):
    def processed() -> tuple[FakeWrapper, str, dict]:
        wrapper = FakeWrapper()
        operation_id, before = add_replacement(wrapper)
        assert run(build_runner(wrapper, RecordingProducer()), operation_id) == Outcome.PROCESSED
        wrapper.requests.clear()
        return wrapper, operation_id, before

    wrapper, operation_id, _ = processed()
    assert roll_back(wrapper, operation_id) == Outcome.STEPS_ROLLED_BACK

    for failing in range(len(wrapper.requests)):
        broken, operation_id, before = processed()
        broken.fail_at, broken.lose_response = failing, lose_response
        assert roll_back(broken, operation_id) == Outcome.STORAGE_UNAVAILABLE

        broken.fail_at = None
        again = run(build_runner(broken, RecordingProducer()), operation_id, "rolling_back")
        assert again in (Outcome.STEPS_ROLLED_BACK, Outcome.STALE), failing
        assert knowledge_base(broken) == before, failing


def test_missing_json_fails_and_the_old_file_returns(wrapper: FakeWrapper, runner: JobRunner):
    """Json потерян: файл уже в корзине, и откат обязан вернуть его на место."""
    operation_id, before = add_replacement(wrapper)
    del wrapper.files[JSON_PATH], before["files"][JSON_PATH]

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED
    assert roll_back(wrapper, operation_id) == Outcome.STEPS_ROLLED_BACK
    assert knowledge_base(wrapper) == before


PNG = image("PNG")
REJECTED = {"type": "rejected", "code": "content_type_mismatch", "extension": "jpg"}


def test_file_of_another_type_is_rejected_with_the_reason_before_the_old_one_is_touched(
    wrapper: FakeWrapper, runner: JobRunner
):
    operation_id, before = add_replacement(wrapper, content=PNG)

    assert run(runner, operation_id) == Outcome.PROCESSING_FAILED

    temp_path = wrapper.operations[operation_id]["params"]["temp_path"]
    assert wrapper.files == before["files"] | {temp_path: PNG}
    assert [step["data"] for step in wrapper.steps[operation_id]][1:] == [REJECTED]

    assert roll_back(wrapper, operation_id) == Outcome.STEPS_ROLLED_BACK
    assert knowledge_base(wrapper) == before
    # Причина ничего не меняла, отменять ее нечего.
    assert [step["data"] for step in wrapper.steps[operation_id]][2:] == [
        {"type": "undo", "step": 1}
    ]


@pytest.mark.parametrize("lose_response", [False, True], ids=["not_done", "response_lost"])
def test_rejection_interrupted_anywhere_is_recorded_once(lose_response: bool):
    wrapper = FakeWrapper()
    operation_id, _ = add_replacement(wrapper, content=PNG)
    assert run(build_runner(wrapper, RecordingProducer()), operation_id) == (
        Outcome.PROCESSING_FAILED
    )

    for failing in range(len(wrapper.requests)):
        broken = FakeWrapper()
        operation_id, _ = add_replacement(broken, content=PNG)
        broken.fail_at, broken.lose_response = failing, lose_response
        runner = build_runner(broken, RecordingProducer())
        assert run(runner, operation_id) == Outcome.STORAGE_UNAVAILABLE

        broken.fail_at = None
        assert run(runner, operation_id) in (Outcome.PROCESSING_FAILED, Outcome.STALE), failing
        assert [step["data"] for step in broken.steps[operation_id]][1:] == [REJECTED], failing
        assert broken.operations[operation_id]["state"] == "processing_failed"


@pytest.mark.parametrize(
    ("extension", "outcome"), [("txt", Outcome.PROCESSED), (None, Outcome.PROCESSING_FAILED)]
)
def test_type_that_cannot_be_proved_needs_the_extension_from_the_client(
    wrapper: FakeWrapper, runner: JobRunner, extension: str | None, outcome: Outcome
):
    operation_id, _ = add_replacement(wrapper, content="текст".encode())
    params = wrapper.operations[operation_id]["params"]
    params["extension"] = extension
    wrapper.index[params["file_id"]]["extension"] = "txt"

    assert run(runner, operation_id) == outcome

    rejected = [s["data"] for s in wrapper.steps[operation_id] if s["data"]["type"] == "rejected"]
    expected = {"type": "rejected", "code": "extension_required", "extension": "txt"}
    assert rejected == ([] if extension else [expected])
