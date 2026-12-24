import base64
import hashlib
import hmac
import json
import unicodedata
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta

import pytest
from conftest import (
    CLIENT_ID,
    CLIENT_NAME,
    SHA256,
    TOKEN_KEY,
    build_client,
    client_headers,
    upload_body,
)
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.metadata import MAX_DEPTH
from access.policy import AccessPolicy
from access.settings import Settings
from access.wrapper_client import OperationType


def test_issued_id_is_recorded_for_the_client(client: TestClient, wrapper: FakeWrapper):
    response = client.post("/operation-ids")

    assert response.status_code == 201
    issued = wrapper.issued[response.json()["operation_id"]]
    assert issued["client_id"] == CLIENT_ID
    expires_at = datetime.fromisoformat(issued["expires_at"])
    assert timedelta(minutes=9) < expires_at - datetime.now(UTC) <= timedelta(minutes=10)


def test_upload_reserves_the_name_locks_the_new_file_and_gives_a_token(
    client: TestClient, wrapper: FakeWrapper
):
    body = upload_body(client)

    response = client.post("/uploads", json=body)

    assert response.status_code == 201
    answer = response.json()
    operation_id = body["operation_id"]
    operation = wrapper.operations[operation_id]
    params = operation["params"]
    assert answer["operation_id"] == operation_id
    assert answer["state"] == "created"
    assert answer["upload_url"] == "https://127.0.0.1:8443/transfers/upload"
    assert answer["expires_at"] == operation["deadline"].replace("+00:00", "Z")
    assert operation["type"] == "upload"
    assert operation["client_id"] == CLIENT_ID
    assert operation["client_name"] == CLIENT_NAME
    assert params | {"file_id": "<new>"} == {
        "source": ["telegram", "чат"],
        "name": "фото.jpg",
        "keep_name": True,
        "size": 3,
        "sha256": SHA256.lower(),
        "metadata": {"caption": "привет"},
        "file_id": "<new>",
        "stored_name": "фото.jpg",
        "extension": "jpg",
        "temp_path": f"temp/{operation_id}/фото.jpg",
    }
    assert wrapper.reservations == {("telegram/чат", "фото.jpg"): operation_id}
    assert wrapper.locks == {params["file_id"]: operation_id}
    assert wrapper.tokens[operation_id] == [answer["upload_token"]]


def test_token_is_a_random_part_signed_with_the_key(client: TestClient):
    token = client.post("/uploads", json=upload_body(client)).json()["upload_token"]

    random_part, signature = token.split(".")
    expected = hmac.digest(TOKEN_KEY.encode(), random_part.encode(), hashlib.sha256)
    assert base64.urlsafe_b64decode(signature + "=") == expected
    assert len(base64.urlsafe_b64decode(random_part + "=")) == 32


def test_upload_without_keeping_the_name_reserves_a_name_from_the_file_id(
    client: TestClient, wrapper: FakeWrapper
):
    body = upload_body(client, keep_name=False)

    assert client.post("/uploads", json=body).status_code == 201

    params = wrapper.operations[body["operation_id"]]["params"]
    assert params["stored_name"] == f"{params['file_id']}.jpg"
    assert params["name"] == "фото.jpg"
    assert params["temp_path"] == f"temp/{body['operation_id']}/{params['file_id']}.jpg"
    assert list(wrapper.reservations) == [("telegram/чат", f"{params['file_id']}.jpg")]


def test_nfc_and_nfd_names_give_the_same_reservation(client: TestClient, wrapper: FakeWrapper):
    nfd = upload_body(
        client,
        source=[unicodedata.normalize("NFD", "café")],
        name=unicodedata.normalize("NFD", "résumé.pdf"),
    )
    nfc = upload_body(client, source=["café"], name="résumé.pdf")

    assert client.post("/uploads", json=nfd).status_code == 201
    response = client.post("/uploads", json=nfc)

    assert response.status_code == 409
    assert response.json()["conflicts"]["names_taken"] == [{"source": "café", "name": "résumé.pdf"}]
    assert list(wrapper.reservations) == [("café", "résumé.pdf")]


def test_repeated_creation_returns_the_same_operation_with_a_new_token(
    client: TestClient, wrapper: FakeWrapper
):
    body = upload_body(client)
    first = client.post("/uploads", json=body).json()

    response = client.post("/uploads", json=body)

    assert response.status_code == 200
    repeat = response.json()
    assert repeat["operation_id"] == first["operation_id"]
    assert repeat["upload_token"] != first["upload_token"]
    # Прежний токен аннулирован заменой, крайний срок не продлен.
    assert wrapper.tokens[body["operation_id"]] == [repeat["upload_token"]]
    assert repeat["expires_at"] == first["expires_at"]
    assert len(wrapper.operations) == 1


def test_repeat_after_the_operation_left_created_gives_its_state_without_a_token(
    client: TestClient, wrapper: FakeWrapper
):
    body = upload_body(client)
    client.post("/uploads", json=body)
    wrapper.operations[body["operation_id"]]["state"] = "uploading"

    response = client.post("/uploads", json=body)

    assert response.status_code == 200
    assert response.json() | {"operation_id": None} == {
        "operation_id": None,
        "state": "uploading",
        "upload_token": None,
        "upload_url": None,
        "expires_at": None,
    }


@pytest.mark.parametrize(
    "change",
    [{"name": "другое.jpg"}, {"size": 4}, {"keep_name": False}, {"metadata": {}}],
)
def test_repeat_that_contradicts_the_operation_is_rejected(
    client: TestClient, wrapper: FakeWrapper, change: dict
):
    body = upload_body(client)
    client.post("/uploads", json=body)

    response = client.post("/uploads", json=body | change)

    assert response.status_code == 409
    assert response.json() == {"code": "params_mismatch"}


def test_taken_name_is_refused_and_the_same_id_can_be_used_again(
    client: TestClient, wrapper: FakeWrapper
):
    wrapper.index.add(("telegram/чат", "фото.jpg"))
    body = upload_body(client)

    refused = client.post("/uploads", json=body)

    assert refused.status_code == 409
    assert refused.json()["code"] == "conflicts"
    assert body["operation_id"] not in wrapper.operations
    assert client.post("/uploads", json=body | {"name": "фото 2.jpg"}).status_code == 201


@pytest.mark.parametrize(
    "change",
    [
        {"size": None},
        {"sha256": None},
        {"sha256": "ab" * 31},
        {"size": -1},
        {"metadata": ["caption"]},
        {"metadata": "caption"},
        {"name": "../photo.jpg"},
        {"source": []},
    ],
)
def test_invalid_upload_is_rejected_before_the_knowledge_base(
    client: TestClient, wrapper: FakeWrapper, change: dict
):
    body = {
        key: value for key, value in (upload_body(client) | change).items() if value is not None
    }

    response = client.post("/uploads", json=body)

    assert response.status_code == 422
    assert wrapper.calls("POST", "/operations") == 0


def nested(levels: int) -> str:
    """Json-объект с вложенностью `levels`, сам объект — первый уровень."""
    return '{"a":' + "[" * (levels - 1) + "]" * (levels - 1) + "}"


def create_with_metadata(client: TestClient, metadata: str):
    """Создание загрузки с метаинформацией, заданной текстом: не любой текст — то, что пришлет
    json-сериализатор."""
    body = json.dumps(upload_body(client) | {"metadata": "@"}).replace('"@"', metadata)
    return client.post("/uploads", content=body, headers={"Content-Type": "application/json"})


@pytest.mark.parametrize(
    "metadata",
    [
        r'{"comment": "ASCII\u0000"}',
        r'{"a\u0000": 1}',
        r'{"caption": "обрезанный эмодзи \ud83d"}',
        r'{"a": [{"\ud83d": 1}]}',
        '{"a": NaN}',
        '{"a": {"b": -Infinity}}',
        '{"a": [1e999]}',
        nested(MAX_DEPTH + 1),
        nested(300),
    ],
)
def test_metadata_that_cannot_be_stored_is_rejected_before_the_knowledge_base(
    client: TestClient, wrapper: FakeWrapper, metadata: str
):
    response = create_with_metadata(client, metadata)

    assert response.status_code == 422
    [error] = response.json()["detail"]
    assert error["loc"] == ["body", "metadata"]
    # Присланное значение в ответе не повторяется: такое в json не закодировать.
    assert set(error) == {"type", "loc", "msg"}
    assert wrapper.calls("POST", "/operations") == 0


def test_unpaired_surrogate_in_the_name_is_rejected_not_failed(client: TestClient):
    # ensure_ascii по умолчанию: суррогат уходит экранированным, как его шлет JavaScript.
    body = json.dumps(upload_body(client, name="фото \ud83d.jpg"))

    response = client.post("/uploads", content=body, headers={"Content-Type": "application/json"})

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "name"]


@pytest.mark.parametrize(
    "metadata", ["{}", r'{"caption": "\ud83d\ude00", "n": [1.5, true, null]}', nested(MAX_DEPTH)]
)
def test_storable_metadata_is_accepted_as_sent(
    client: TestClient, wrapper: FakeWrapper, metadata: str
):
    response = create_with_metadata(client, metadata)

    assert response.status_code == 201
    operation = wrapper.operations[response.json()["operation_id"]]
    assert operation["params"]["metadata"] == json.loads(metadata)


def test_file_larger_than_allowed_is_rejected(
    client: TestClient, wrapper: FakeWrapper, settings: Settings
):
    body = upload_body(client, size=settings.max_file_size + 1)

    response = client.post("/uploads", json=body)

    assert response.status_code == 422
    assert response.json() == {"code": "file_too_large"}
    assert wrapper.calls("POST", "/operations") == 0
    assert client.post("/uploads", json=body | {"size": settings.max_file_size}).status_code == 201


def test_id_that_was_not_issued_to_the_client_is_rejected(client: TestClient):
    other = client_headers(str(uuid.uuid4()))
    issued_to_other = client.post("/operation-ids", headers=other).json()["operation_id"]
    used_by_other = client.post("/operation-ids", headers=other).json()["operation_id"]
    body = upload_body(client)
    created = client.post("/uploads", json=body | {"operation_id": used_by_other}, headers=other)
    assert created.status_code == 201

    for operation_id in (str(uuid.uuid4()), issued_to_other, used_by_other):
        response = client.post("/uploads", json=body | {"operation_id": operation_id})
        assert response.status_code == 409
        assert response.json() == {"code": "id_not_issued"}


def test_unavailable_wrapper_gives_storage_unavailable(client: TestClient, wrapper: FakeWrapper):
    body = upload_body(client)
    wrapper.unavailable = True

    for response in (client.post("/operation-ids"), client.post("/uploads", json=body)):
        assert response.status_code == 503
        assert response.json() == {"code": "storage_unavailable"}


def test_operation_state_is_visible_only_to_its_client(client: TestClient):
    body = upload_body(client)
    client.post("/uploads", json=body)
    path = f"/operations/{body['operation_id']}"

    assert client.get(path).json() == {
        "operation_id": body["operation_id"],
        "type": "upload",
        "state": "created",
        "failure": None,
    }
    assert client.get(path, headers=client_headers(str(uuid.uuid4()))).status_code == 404
    assert client.get(f"/operations/{uuid.uuid4()}").status_code == 404


def test_policy_is_asked_before_creation(wrapper: FakeWrapper, settings: Settings):
    class DenyAll(AccessPolicy):
        def allows(
            self, client_id: uuid.UUID, action: OperationType, file_ids: Collection[uuid.UUID]
        ) -> bool:
            return False

    with build_client(wrapper, settings, DenyAll()) as client:
        response = client.post("/uploads", json=upload_body(client))

    assert response.status_code == 403
    assert wrapper.calls("POST", "/operations") == 0


def test_request_without_client_headers_is_rejected(client: TestClient):
    response = client.post("/operation-ids", headers={"X-Client-Id": "", "X-Client-Name": ""})

    assert response.status_code == 422
