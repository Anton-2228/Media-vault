import uuid

import httpx2 as httpx
import pytest
from conftest import client_headers
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

FILE_ID = str(uuid.uuid4())
SHA256 = "ab" * 32


def _issue_id(client: TestClient, headers: dict[str, str]) -> str:
    response = client.post("/operation-ids", headers=headers)
    assert response.status_code == 201
    return response.json()["operation_id"]


@pytest.mark.parametrize(
    ("path", "body_for"),
    [
        (
            "/uploads",
            lambda op_id: {
                "operation_id": op_id,
                "source": ["telegram", "chat"],
                "name": "photo.jpg",
                "keep_name": True,
                "size": 10,
                "sha256": SHA256,
            },
        ),
        (
            "/replacements",
            lambda op_id: {
                "operation_id": op_id,
                "file_id": FILE_ID,
                "size": 10,
                "sha256": SHA256,
            },
        ),
        (
            "/metadata-changes",
            lambda op_id: {
                "operation_id": op_id,
                "file_id": FILE_ID,
                "update": {"caption": "x"},
            },
        ),
        (
            "/deletions",
            lambda op_id: {"operation_id": op_id, "file_ids": [FILE_ID]},
        ),
        ("/downloads", lambda _: {"file_ids": [FILE_ID]}),
        ("/metadata-queries", lambda _: {"file_ids": [FILE_ID]}),
        ("/source-listings", lambda _: {}),
    ],
    ids=[
        "upload",
        "replacement",
        "metadata_change",
        "deletion",
        "download",
        "metadata_query",
        "source_listing",
    ],
)
def test_operations_and_queries_return_system_initializing_while_rebuilding(
    client: TestClient, wrapper: FakeWrapper, path: str, body_for
):
    headers = client_headers()
    op_id = _issue_id(client, headers)
    wrapper.rebuilding = True

    response = client.post(path, headers=headers, json=body_for(op_id))

    assert response.status_code == 503
    assert response.json() == {"code": "system_initializing"}
    assert wrapper.operations == {}
    # Выданный id остался действительным.
    assert op_id in wrapper.issued


def test_upload_succeeds_with_same_issued_id_after_rebuild_finishes(
    client: TestClient, wrapper: FakeWrapper
):
    headers = client_headers()
    op_id = _issue_id(client, headers)
    body = {
        "operation_id": op_id,
        "source": ["telegram", "chat"],
        "name": "photo.jpg",
        "keep_name": True,
        "size": 10,
        "sha256": SHA256,
    }

    wrapper.rebuilding = True
    assert client.post("/uploads", headers=headers, json=body).status_code == 503

    wrapper.rebuilding = False
    response = client.post("/uploads", headers=headers, json=body)
    assert response.status_code == 201


def test_replacement_returns_system_initializing_if_rebuild_starts_after_index_check(
    client: TestClient, wrapper: FakeWrapper
):
    headers = client_headers()
    op_id = _issue_id(client, headers)
    wrapper.index_entries.append(
        {
            "file_id": FILE_ID,
            "name": "photo.jpg",
            "extension": "jpg",
            "file_path": "file_storage/telegram/chat/photo.jpg",
            "metadata_path": "metadata/telegram/chat/photo.jpg.json",
            "sha256": SHA256,
            "added_at": "2026-12-12T10:00:00Z",
            "modified_at": "2026-12-12T10:00:00Z",
        }
    )

    def start_rebuild_before_create(request: httpx.Request) -> None:
        if request.method == "POST" and request.url.path == "/operations":
            wrapper.rebuilding = True
        return None

    wrapper.before_request = start_rebuild_before_create

    response = client.post(
        "/replacements",
        headers=headers,
        json={"operation_id": op_id, "file_id": FILE_ID, "size": 10, "sha256": SHA256},
    )

    assert response.status_code == 503
    assert response.json() == {"code": "system_initializing"}
