import base64
import json
import logging
import unicodedata
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta

import pytest
from conftest import CLIENT_ID, CLIENT_NAME, build_client
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.metrics import METADATA_DIVERGENCES
from access.policy import AccessPolicy
from access.settings import Settings
from access.wrapper_client import OperationType

ADDED_AT = "2026-12-12T10:00:00+00:00"
SHA256 = "ab" * 32


def json_path(name: str) -> str:
    return f"metadata/telegram/чат/{name}.json"


def metadata(file_id: str, name: str, changed_at: str = ADDED_AT, sha256: str = SHA256) -> dict:
    """Json файла с полями, которые сервис доступа сверяет с индексной записью."""
    history = [{"change_type": "added", "changed_at": changed_at}]
    return {
        "system": {"file_id": file_id, "name": name, "sha256": sha256, "history": history},
        "custom": {},
    }


def indexed(wrapper: FakeWrapper, name: str, added_at: str = ADDED_AT) -> str:
    """Файл в индексе обертки и его json в хранилище. Возвращает id файла."""
    file_id = str(uuid.uuid4())
    wrapper.index_entries.append(
        {
            "file_id": file_id,
            "name": name,
            "extension": name.rpartition(".")[2],
            "metadata_path": json_path(name),
            "sha256": SHA256,
            "added_at": added_at,
            "modified_at": added_at,
            "source": "telegram/чат",
        }
    )
    content = metadata(file_id, name, added_at)
    wrapper.files[json_path(name)] = json.dumps(content, ensure_ascii=False).encode()
    return file_id


def ids(answer: dict) -> list[str]:
    return [file["system"]["file_id"] for file in answer["files"]]


def query(client: TestClient, **body) -> dict:
    response = client.post("/metadata-queries", json=body)
    assert response.status_code == 200, response.json()
    return response.json()


def searches(wrapper: FakeWrapper) -> list[dict]:
    """Тела запросов поиска, которые сервис доступа отправил обертке."""
    return [
        json.loads(request.content)
        for request in wrapper.requests
        if request.url.path == "/index/search"
    ]


def test_query_by_ids_returns_metadata_and_records_the_operation(
    client: TestClient, wrapper: FakeWrapper
):
    wanted = indexed(wrapper, "1.jpg")
    indexed(wrapper, "2.jpg")
    missing = str(uuid.uuid4())

    answer = query(client, file_ids=[wanted, missing])

    assert answer["files"] == [metadata(wanted, "1.jpg")]
    assert answer["changing"] == []
    assert answer["next_cursor"] is None
    operation = wrapper.operations[answer["operation_id"]]
    assert operation["type"] == "metadata_query"
    assert operation["state"] == "completed"
    assert (operation["client_id"], operation["client_name"]) == (CLIENT_ID, CLIENT_NAME)
    assert operation["params"]["file_ids"] == [wanted, missing]
    assert [step["data"] for step in wrapper.steps[answer["operation_id"]]] == [
        {"type": "query_result", "found": 1, "changing": [], "diverged": [], "next_cursor": None}
    ]
    deadline = datetime.fromisoformat(operation["deadline"]) - datetime.now(UTC)
    assert timedelta(seconds=50) < deadline <= timedelta(seconds=60)


def test_every_query_is_its_own_operation_without_an_issued_id(
    client: TestClient, wrapper: FakeWrapper
):
    first, second = query(client), query(client)

    assert first["operation_id"] != second["operation_id"]
    assert wrapper.issued == {}
    assert {operation["state"] for operation in wrapper.operations.values()} == {"completed"}


def test_filters_reach_the_index_search_and_the_operation(client: TestClient, wrapper: FakeWrapper):
    client_id = str(uuid.uuid4())
    filters = {
        "client_id": client_id,
        "client_role": "last_modified",
        "source": ["telegram", "чат"],
        "extension": "jpg",
    }

    answer = query(client, filters=filters, limit=10)

    assert searches(wrapper) == [
        {
            "client_id": client_id,
            "client_role": "last_modified",
            "source": "telegram/чат",
            "extension": "jpg",
            "limit": 10,
        }
    ]
    params = wrapper.operations[answer["operation_id"]]["params"]
    assert params == {"file_ids": None, "filters": filters, "limit": 10, "cursor": None}


def test_source_and_extension_in_nfd_search_the_same_as_in_nfc(
    client: TestClient, wrapper: FakeWrapper
):
    nfc = {"source": ["café", "ёлка"], "extension": "ё"}
    nfd = {
        "source": [unicodedata.normalize("NFD", element) for element in nfc["source"]],
        "extension": unicodedata.normalize("NFD", nfc["extension"]),
    }
    assert nfd != nfc

    query(client, filters=nfc)
    query(client, filters=nfd)

    first, second = searches(wrapper)
    assert first == second
    assert first["source"] == "café/ёлка"


@pytest.mark.parametrize(
    "filters",
    [
        {"source": [".."]},
        {"source": ["a/b"]},
        {"source": []},
        {"source": ["x"] * 33},
        {"client_role": "owner"},
    ],
)
def test_invalid_filter_is_rejected_without_an_operation(
    client: TestClient, wrapper: FakeWrapper, filters: dict
):
    response = client.post("/metadata-queries", json={"filters": filters})

    assert response.status_code == 422
    assert wrapper.operations == {}


@pytest.mark.parametrize("extension", [r"jpg\u0000", r"\ud83d"])
def test_extension_that_cannot_be_stored_is_rejected_without_an_operation(
    client: TestClient, wrapper: FakeWrapper, extension: str
):
    body = f'{{"filters": {{"extension": "{extension}"}}}}'

    response = client.post(
        "/metadata-queries", content=body, headers={"Content-Type": "application/json"}
    )

    assert response.status_code == 422
    assert wrapper.operations == {}


def test_pages_follow_the_cursor_one_operation_each(client: TestClient, wrapper: FakeWrapper):
    files = [
        indexed(wrapper, f"{number}.jpg", f"2026-12-12T1{number}:00:00+00:00")
        for number in range(3)
    ]

    first = query(client, limit=2)
    second = query(client, limit=2, cursor=first["next_cursor"])

    assert [file["system"]["file_id"] for file in first["files"]] == files[:2]
    assert [file["system"]["file_id"] for file in second["files"]] == files[2:]
    assert second["next_cursor"] is None
    assert first["operation_id"] != second["operation_id"]
    cursor = wrapper.operations[second["operation_id"]]["params"]["cursor"]
    assert cursor["file_id"] == files[1]
    assert datetime.fromisoformat(cursor["added_at"]) == datetime(2026, 12, 12, 11, tzinfo=UTC)
    assert wrapper.steps[first["operation_id"]][0]["data"]["next_cursor"] == first["next_cursor"]


def test_page_is_cut_to_the_configured_maximum(wrapper: FakeWrapper):
    for number in range(3):
        indexed(wrapper, f"{number}.jpg", f"2026-12-12T1{number}:00:00+00:00")
    settings = Settings(token_key="k" * 32, max_page_size=2)

    with build_client(wrapper, settings) as client:
        answer = query(client, limit=100)

    assert len(answer["files"]) == 2
    assert answer["next_cursor"] is not None
    assert wrapper.operations[answer["operation_id"]]["params"]["limit"] == 2


@pytest.mark.parametrize(
    "cursor",
    [
        "not a cursor",
        base64.urlsafe_b64encode(b'{"added_at": "2026-12-12T10:00:00"}').decode(),
        base64.urlsafe_b64encode(
            json.dumps({"added_at": "2026-12-12T10:00:00", "file_id": str(uuid.uuid4())}).encode()
        ).decode(),
    ],
)
def test_bad_cursor_is_rejected(client: TestClient, wrapper: FakeWrapper, cursor: str):
    assert client.post("/metadata-queries", json={"cursor": cursor}).status_code == 422
    assert wrapper.operations == {}


def test_failed_reading_moves_the_operation_to_failed(client: TestClient, wrapper: FakeWrapper):
    indexed(wrapper, "1.jpg")
    wrapper.unreadable.add("metadata/telegram/чат/1.jpg.json")

    response = client.post("/metadata-queries", json={})

    assert response.status_code == 503
    assert response.json() == {"code": "storage_unavailable"}
    [operation] = wrapper.operations.values()
    assert operation["state"] == "failed"
    assert operation["id"] not in wrapper.steps


def test_policy_is_asked_with_the_requested_files(wrapper: FakeWrapper, settings: Settings):
    asked = []

    class DenyAll(AccessPolicy):
        def allows(
            self, client_id: uuid.UUID, action: OperationType, file_ids: Collection[uuid.UUID]
        ) -> bool:
            asked.append((action, list(file_ids)))
            return False

    file_id = uuid.uuid4()
    with build_client(wrapper, settings, DenyAll()) as client:
        response = client.post("/metadata-queries", json={"file_ids": [str(file_id)]})

    assert response.status_code == 403
    assert asked == [(OperationType.METADATA_QUERY, [file_id])]
    assert wrapper.operations == {}


def step_data(wrapper: FakeWrapper, answer: dict) -> dict:
    [step] = wrapper.steps[answer["operation_id"]]
    return step["data"]


def test_file_locked_while_its_json_is_read_is_listed_as_changing(
    client: TestClient, wrapper: FakeWrapper
):
    free, locked = indexed(wrapper, "1.jpg"), indexed(wrapper, "2.jpg")
    # Блокировка появляется во время чтения json: проверка до чтения ее бы не увидела.
    wrapper.read_hooks[json_path("2.jpg")] = lambda: wrapper.locks.update({locked: "operation"})

    answer = query(client)

    assert ids(answer) == [free]
    assert answer["changing"] == [locked]
    assert step_data(wrapper, answer)["changing"] == [locked]
    assert wrapper.operations[answer["operation_id"]]["state"] == "completed"


def test_missing_json_of_a_locked_file_is_not_a_divergence(
    client: TestClient, wrapper: FakeWrapper, caplog: pytest.LogCaptureFixture
):
    file_id = indexed(wrapper, "1.jpg")
    # Изменяющая операция переложила json в свою корзину.
    del wrapper.files[json_path("1.jpg")]
    wrapper.locks[file_id] = "operation"
    divergences = METADATA_DIVERGENCES._value.get()

    with caplog.at_level(logging.ERROR, logger="access.queries"):
        answer = query(client)

    assert (answer["files"], answer["changing"]) == ([], [file_id])
    assert len(searches(wrapper)) == 1
    assert METADATA_DIVERGENCES._value.get() == divergences
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]


def test_divergence_after_a_reread_is_logged_and_other_files_are_returned(
    client: TestClient, wrapper: FakeWrapper, caplog: pytest.LogCaptureFixture
):
    # Разные даты добавления: повторный поиск отдает записи в этом порядке.
    good, bad, gone = (
        indexed(wrapper, f"{number}.jpg", f"2026-12-12T1{number}:00:00+00:00")
        for number in range(1, 4)
    )
    wrapper.files[json_path("2.jpg")] = json.dumps(
        metadata(bad, "2.jpg", sha256="cd" * 32)
    ).encode()
    del wrapper.files[json_path("3.jpg")]
    divergences = METADATA_DIVERGENCES._value.get()

    with caplog.at_level(logging.ERROR, logger="access.queries"):
        answer = query(client)

    assert (ids(answer), answer["changing"]) == ([good], [])
    assert searches(wrapper)[1] == {"file_ids": [bad, gone], "limit": 2}
    assert METADATA_DIVERGENCES._value.get() == divergences + 2
    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert [str(record.file_id) for record in errors] == [bad, gone]
    assert {record.operation_id for record in errors} == {uuid.UUID(answer["operation_id"])}
    assert step_data(wrapper, answer)["diverged"] == [bad, gone]
    assert wrapper.operations[answer["operation_id"]]["state"] == "completed"


def test_operation_finished_between_index_and_json_reads_needs_only_a_reread(
    client: TestClient, wrapper: FakeWrapper, caplog: pytest.LogCaptureFixture
):
    file_id = indexed(wrapper, "1.jpg")
    changed_at = "2026-12-13T10:00:00+00:00"
    # Индекс прочитан до изменения файла, json — после: изменение закончилось между чтениями.
    newer = metadata(file_id, "1.jpg", changed_at)
    wrapper.files[json_path("1.jpg")] = json.dumps(newer).encode()
    entry = wrapper.index_entries[0]
    wrapper.read_hooks[json_path("1.jpg")] = lambda: entry.update(modified_at=changed_at)

    with caplog.at_level(logging.ERROR, logger="access.queries"):
        answer = query(client)

    assert answer["files"] == [newer]
    assert len(searches(wrapper)) == 2
    assert step_data(wrapper, answer)["diverged"] == []
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]


def test_file_deleted_between_reads_is_left_out_without_an_error(
    client: TestClient, wrapper: FakeWrapper, caplog: pytest.LogCaptureFixture
):
    indexed(wrapper, "1.jpg")
    del wrapper.files[json_path("1.jpg")]
    wrapper.read_hooks[json_path("1.jpg")] = wrapper.index_entries.clear

    with caplog.at_level(logging.ERROR, logger="access.queries"):
        answer = query(client)

    assert (answer["files"], answer["changing"]) == ([], [])
    assert step_data(wrapper, answer)["diverged"] == []
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]


def test_cursor_follows_the_last_found_entry_even_if_it_is_changing(
    client: TestClient, wrapper: FakeWrapper
):
    files = [
        indexed(wrapper, f"{number}.jpg", f"2026-12-12T1{number}:00:00+00:00")
        for number in range(3)
    ]
    wrapper.locks[files[1]] = "operation"

    first = query(client, limit=2)
    second = query(client, limit=2, cursor=first["next_cursor"])

    assert (ids(first), first["changing"]) == (files[:1], files[1:2])
    assert ids(second) == files[2:]


def list_sources(client: TestClient, **body):
    return client.post("/source-listings", json=body)


def test_top_level_listing_is_an_operation_with_the_count_found(
    client: TestClient, wrapper: FakeWrapper
):
    telegram = {"name": "telegram", "has_subsources": True, "files": 0}
    wrapper.listings[None] = [
        telegram | {"unknown": 1},
        {"name": "phone", "has_subsources": False, "files": 4},
    ]

    response = list_sources(client)

    assert response.status_code == 200
    answer = response.json()
    assert answer["sources"][0] == telegram
    operation = wrapper.operations[answer["operation_id"]]
    assert (operation["type"], operation["state"]) == ("source_listing", "completed")
    assert (operation["client_id"], operation["params"]) == (CLIENT_ID, {"source": None})
    assert step_data(wrapper, answer) == {"type": "listing_result", "found": 2}
    deadline = datetime.fromisoformat(operation["deadline"]) - datetime.now(UTC)
    assert timedelta(seconds=50) < deadline <= timedelta(seconds=60)


def test_subsources_are_asked_for_the_source_in_nfc(client: TestClient, wrapper: FakeWrapper):
    wrapper.listings["café/ёлка"] = []
    nfd = [unicodedata.normalize("NFD", element) for element in ("café", "ёлка")]

    response = list_sources(client, source=nfd)

    assert response.status_code == 200
    assert response.json()["sources"] == []
    [request] = [r for r in wrapper.requests if r.url.path == "/index/sources"]
    assert json.loads(request.content) == {"source": "café/ёлка"}
    operation = wrapper.operations[response.json()["operation_id"]]
    assert operation["params"] == {"source": ["café", "ёлка"]}


def test_missing_source_ends_the_operation_failed(client: TestClient, wrapper: FakeWrapper):
    response = list_sources(client, source=["нет"])

    assert response.status_code == 404
    [operation] = wrapper.operations.values()
    assert response.json() == {"code": "source_not_found", "operation_id": operation["id"]}
    assert operation["state"] == "failed"
    assert operation["id"] not in wrapper.steps


@pytest.mark.parametrize("source", [[".."], [], ["a/b"], ["x"] * 33])
def test_invalid_source_listing_is_rejected_without_an_operation(
    client: TestClient, wrapper: FakeWrapper, source: list[str]
):
    assert list_sources(client, source=source).status_code == 422
    assert wrapper.operations == {}
