import copy
import json
import logging
import uuid

import httpx2 as httpx
import pytest
from conftest import RecordingProducer, add_upload, build_runner, run
from fake_wrapper import FakeWrapper

from processing.jobs import Outcome
from processing.metrics import (
    INDEX_SCAN_FILES_INDEXED,
    INDEX_SCAN_FILES_PROCESSED,
    INDEX_SCAN_FILES_SKIPPED,
    INDEX_SCAN_FILES_TOTAL,
    INDEX_SCAN_IN_PROGRESS,
)
from processing.scanner import IndexScanner
from processing.settings import Settings
from processing.tasks import REBUILD_INDEX_TASK, create_celery, register_tasks
from processing.wrapper_client import HttpWrapperClient, WrapperUnavailableError


def wrapper_client(wrapper: FakeWrapper) -> HttpWrapperClient:
    http = httpx.Client(
        base_url="http://wrapper:8000", transport=httpx.MockTransport(wrapper.handle)
    )
    return HttpWrapperClient(http)


def populate_file(wrapper: FakeWrapper, source: list[str], name: str) -> str:
    """Провести настоящую загрузку файла, чтобы в хранилище и индексе появились файл, json и
    история."""
    producer = RecordingProducer()
    runner = build_runner(wrapper, producer)
    operation_id = add_upload(wrapper)
    operation = wrapper.operations[operation_id]
    old_temp = operation["params"]["temp_path"]
    new_temp = f"temp/{operation_id}/{name}"
    wrapper.files[new_temp] = wrapper.files.pop(old_temp)
    operation["params"] |= {
        "source": source,
        "name": name,
        "stored_name": name,
        "extension": name.rsplit(".", 1)[1] if "." in name else "",
        "temp_path": new_temp,
    }
    assert run(runner, operation_id) == Outcome.PROCESSED
    return operation["params"]["file_id"]


def test_cleared_index_rebuilt_from_storage_matches_original(wrapper: FakeWrapper):
    populate_file(wrapper, ["telegram", "chat"], "a.jpg")
    populate_file(wrapper, ["phone"], "b.png")
    original_index = copy.deepcopy(wrapper.index)
    original_history = copy.deepcopy(wrapper.history)

    wrapper.index.clear()
    wrapper.history.clear()

    indexed_before = INDEX_SCAN_FILES_INDEXED._value.get()
    result = IndexScanner(wrapper_client(wrapper)).scan()

    assert (result.ran, result.total, result.indexed, result.skipped) == (True, 2, 2, 0)
    assert wrapper.rebuilding is False
    assert wrapper.index == original_index
    assert wrapper.history == original_history
    assert INDEX_SCAN_IN_PROGRESS._value.get() == 0
    assert INDEX_SCAN_FILES_TOTAL._value.get() == 2
    assert INDEX_SCAN_FILES_PROCESSED._value.get() == 2
    assert INDEX_SCAN_FILES_INDEXED._value.get() == indexed_before + 2


def test_corrupt_json_is_skipped_with_error_and_valid_files_are_indexed(
    wrapper: FakeWrapper, caplog: pytest.LogCaptureFixture
):
    file_id = populate_file(wrapper, ["telegram"], "ok.jpg")
    original_index = copy.deepcopy(wrapper.index)
    wrapper.index.clear()
    wrapper.history.clear()

    wrapper.files["metadata/telegram/broken.json"] = b"{not json"
    wrapper.files["metadata/telegram/empty_history.json"] = json.dumps(
        {
            "system": {
                "file_id": str(uuid.uuid4()),
                "source": ["telegram"],
                "name": "x.jpg",
                "history": [],
            }
        }
    ).encode()
    wrapper.files["metadata/telegram/non_utf8.json"] = b"\xff\xfe"

    skipped_before = INDEX_SCAN_FILES_SKIPPED.labels("invalid_json")._value.get()
    with caplog.at_level(logging.ERROR, logger="processing.scanner"):
        result = IndexScanner(wrapper_client(wrapper)).scan()

    assert (result.ran, result.total, result.indexed, result.skipped) == (True, 4, 1, 3)
    assert set(wrapper.index) == {file_id}
    assert wrapper.index == original_index
    assert wrapper.rebuilding is False
    assert INDEX_SCAN_FILES_SKIPPED.labels("invalid_json")._value.get() == skipped_before + 3
    errors = [
        r for r in caplog.records if r.name == "processing.scanner" and r.levelno == logging.ERROR
    ]
    assert len(errors) == 3


def test_duplicate_path_in_json_is_skipped_with_error(
    wrapper: FakeWrapper, caplog: pytest.LogCaptureFixture
):
    file_id = populate_file(wrapper, ["telegram"], "a.jpg")
    duplicate = json.loads(wrapper.files["metadata/telegram/a.jpg.json"])
    duplicate["system"]["file_id"] = str(uuid.uuid4())
    wrapper.files["metadata/telegram/duplicate_copy.json"] = json.dumps(duplicate).encode()
    wrapper.index.clear()
    wrapper.history.clear()

    skipped_before = INDEX_SCAN_FILES_SKIPPED.labels("name_taken")._value.get()
    with caplog.at_level(logging.ERROR, logger="processing.scanner"):
        result = IndexScanner(wrapper_client(wrapper)).scan()

    assert (result.ran, result.total, result.indexed, result.skipped) == (True, 2, 1, 1)
    assert set(wrapper.index) == {file_id}
    assert wrapper.rebuilding is False
    assert INDEX_SCAN_FILES_SKIPPED.labels("name_taken")._value.get() == skipped_before + 1
    errors = [
        r for r in caplog.records if r.name == "processing.scanner" and r.levelno == logging.ERROR
    ]
    assert len(errors) == 1


def test_scan_on_built_index_changes_nothing(wrapper: FakeWrapper):
    populate_file(wrapper, ["telegram"], "a.jpg")
    original_index = copy.deepcopy(wrapper.index)
    wrapper.requests.clear()

    result = IndexScanner(wrapper_client(wrapper)).scan()

    assert result.ran is False
    assert wrapper.index == original_index
    assert wrapper.rebuilding is False
    assert wrapper.requests == [("GET", "/index/status")]


def test_scan_on_empty_storage_changes_nothing(wrapper: FakeWrapper):
    result = IndexScanner(wrapper_client(wrapper)).scan()

    assert result.ran is False
    assert wrapper.rebuilding is False
    assert ("POST", "/index/rebuild/start") not in wrapper.requests


def test_force_rebuild_clears_non_empty_index_and_rebuilds(wrapper: FakeWrapper):
    file_id = populate_file(wrapper, ["telegram"], "real.jpg")
    original_entry = copy.deepcopy(wrapper.index[file_id])
    # Лишняя запись в индексе, которой нет в `metadata/`: полное перестроение ее уберет.
    stale_id = str(uuid.uuid4())
    wrapper.index[stale_id] = original_entry | {"file_id": stale_id, "name": "ghost.jpg"}

    result = IndexScanner(wrapper_client(wrapper)).scan(force=True)

    assert (result.ran, result.total, result.indexed, result.skipped) == (True, 1, 1, 0)
    assert wrapper.rebuilding is False
    assert list(wrapper.index) == [file_id]
    assert wrapper.index[file_id] == original_entry


def test_interrupted_scan_keeps_rebuilding_flag_and_resumes_on_retry(wrapper: FakeWrapper):
    file_a = populate_file(wrapper, ["telegram"], "a.jpg")
    file_b = populate_file(wrapper, ["telegram"], "b.jpg")
    wrapper.index.clear()
    wrapper.history.clear()
    wrapper.requests.clear()

    # Обрыв на чтении второго файла (запросы: status, list, start, read a, create a, read b).
    wrapper.fail_at = 5
    scanner = IndexScanner(wrapper_client(wrapper))
    with pytest.raises(WrapperUnavailableError):
        scanner.scan()

    assert wrapper.rebuilding is True
    assert set(wrapper.index) == {file_a}
    assert INDEX_SCAN_IN_PROGRESS._value.get() == 0

    # Повтор задачи видит `rebuilding=True`, доиндексирует оставшийся файл и снимает признак.
    wrapper.fail_at = None
    result = scanner.scan()

    assert (result.ran, result.total, result.indexed, result.skipped) == (True, 2, 2, 0)
    assert wrapper.rebuilding is False
    assert set(wrapper.index) == {file_a, file_b}


def test_celery_app_configuration_and_task_execution(wrapper: FakeWrapper):
    populate_file(wrapper, ["telegram"], "a.jpg")
    wrapper.index.clear()
    wrapper.history.clear()

    app = create_celery(Settings())
    register_tasks(app, IndexScanner(wrapper_client(wrapper)))

    assert app.conf.task_default_queue == "processing"
    assert app.conf.task_acks_late is True
    assert app.conf.worker_pool == "threads"

    app.tasks[REBUILD_INDEX_TASK].apply(kwargs={"force": False}).get()
    assert len(wrapper.index) == 1
    assert wrapper.rebuilding is False
