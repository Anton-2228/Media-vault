import base64
import json
import unicodedata
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta

import pytest
from conftest import CLIENT_ID, CLIENT_NAME, build_client
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.policy import AccessPolicy
from access.settings import Settings
from access.wrapper_client import OperationType


def indexed(wrapper: FakeWrapper, name: str, added_at: str = "2026-12-12T10:00:00+00:00") -> str:
    """Файл в индексе обертки и его json в хранилище. Возвращает id файла."""
    file_id = str(uuid.uuid4())
    path = f"metadata/telegram/чат/{name}.json"
    wrapper.index_entries.append(
        {"file_id": file_id, "metadata_path": path, "added_at": added_at, "source": "telegram/чат"}
    )
    content = {"system": {"file_id": file_id, "name": name}, "custom": {}}
    wrapper.files[path] = json.dumps(content, ensure_ascii=False).encode()
    return file_id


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

    assert answer["files"] == [{"system": {"file_id": wanted, "name": "1.jpg"}, "custom": {}}]
    assert answer["next_cursor"] is None
    operation = wrapper.operations[answer["operation_id"]]
    assert operation["type"] == "metadata_query"
    assert operation["state"] == "completed"
    assert (operation["client_id"], operation["client_name"]) == (CLIENT_ID, CLIENT_NAME)
    assert operation["params"]["file_ids"] == [wanted, missing]
    assert [step["data"] for step in wrapper.steps[answer["operation_id"]]] == [
        {"type": "query_result", "found": 1, "next_cursor": None}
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
