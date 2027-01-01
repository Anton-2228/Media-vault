import json
import logging
import unicodedata
import uuid
from urllib.parse import quote

import pytest
from fastapi.testclient import TestClient

from subscriptions.logs import JsonFormatter


def client_headers(client_id: uuid.UUID, name: str = "Телеграм-сборщик") -> dict[str, str]:
    return {
        "X-Client-Id": str(client_id),
        "X-Client-Name": quote(name, safe=""),
        "X-Client-Token-Expires-At": "2026-12-31T23:59:59+00:00",
    }


def test_subscription_crud_lifecycle(client: TestClient, caplog: pytest.LogCaptureFixture):
    subscriber_id = uuid.uuid4()
    actor_id = uuid.uuid4()
    headers = client_headers(subscriber_id)

    with caplog.at_level(logging.INFO):
        created_resp = client.post(
            "/subscriptions",
            headers=headers,
            json={
                "change_type": "added",
                "filters": {
                    "client_id": str(actor_id),
                    "source": ["telegram", "chat"],
                    "extension": "mp4",
                    "unknown_filter": "ignored",
                },
                "unknown_top_level": 42,
            },
        )
    assert created_resp.status_code == 201
    created = created_resp.json()
    subscription_id = created["subscription_id"]
    assert uuid.UUID(subscription_id)
    assert created["change_type"] == "added"
    assert created["filters"] == {
        "client_id": str(actor_id),
        "client_name": None,
        "source": ["telegram", "chat"],
        "extension": "mp4",
    }

    # Просмотр по id и списком.
    fetched = client.get(f"/subscriptions/{subscription_id}", headers=headers)
    assert fetched.status_code == 200
    assert fetched.json() == created

    listed = client.get("/subscriptions", headers=headers)
    assert listed.status_code == 200
    assert listed.json() == {"subscriptions": [created]}

    # Изменение вида события и переключение фильтра с client_id на client_name.
    updated_resp = client.put(
        f"/subscriptions/{subscription_id}",
        headers=headers,
        json={
            "change_type": "metadata_changed",
            "filters": {
                "client_name": "  phone-sync  ",
                "source": ["phone", "camera"],
                "extension": "",
            },
        },
    )
    assert updated_resp.status_code == 200
    updated = updated_resp.json()
    assert updated["subscription_id"] == subscription_id
    assert updated["change_type"] == "metadata_changed"
    assert updated["filters"] == {
        "client_id": None,
        "client_name": "phone-sync",
        "source": ["phone", "camera"],
        "extension": "",
    }
    assert updated["created_at"] == created["created_at"]
    assert updated["updated_at"] >= created["updated_at"]

    # Сброс фильтров (подписка на все удаления).
    cleared_resp = client.put(
        f"/subscriptions/{subscription_id}",
        headers=headers,
        json={"change_type": "deleted"},
    )
    assert cleared_resp.status_code == 200
    assert cleared_resp.json()["filters"] == {
        "client_id": None,
        "client_name": None,
        "source": None,
        "extension": None,
    }

    # Удаление и повторное удаление.
    deleted = client.delete(f"/subscriptions/{subscription_id}", headers=headers)
    assert deleted.status_code == 204
    assert deleted.content == b""

    assert client.get(f"/subscriptions/{subscription_id}", headers=headers).status_code == 404
    assert client.delete(f"/subscriptions/{subscription_id}", headers=headers).status_code == 404
    assert client.get("/subscriptions", headers=headers).json() == {"subscriptions": []}

    # В логах есть client_id и subscription_id.
    formatted = [json.loads(JsonFormatter().format(record)) for record in caplog.records]
    assert any(
        entry.get("client_id") == str(subscriber_id)
        and entry.get("subscription_id") == subscription_id
        for entry in formatted
    )


def test_source_in_nfc_and_nfd_produce_identical_subscription_filters(client: TestClient):
    headers = client_headers(uuid.uuid4())
    nfc_source = ["café", "ёлка"]
    nfd_source = [unicodedata.normalize("NFD", element) for element in nfc_source]
    assert nfd_source != nfc_source

    nfc_ext = "ёж"
    nfd_ext = unicodedata.normalize("NFD", nfc_ext)
    assert nfd_ext != nfc_ext

    resp_nfc = client.post(
        "/subscriptions",
        headers=headers,
        json={"change_type": "added", "filters": {"source": nfc_source, "extension": nfc_ext}},
    )
    resp_nfd = client.post(
        "/subscriptions",
        headers=headers,
        json={"change_type": "added", "filters": {"source": nfd_source, "extension": nfd_ext}},
    )

    assert resp_nfc.status_code == 201
    assert resp_nfd.status_code == 201
    assert resp_nfd.json()["filters"] == resp_nfc.json()["filters"]
    assert resp_nfd.json()["filters"]["source"] == nfc_source
    assert resp_nfd.json()["filters"]["extension"] == nfc_ext


def test_foreign_subscription_cannot_be_viewed_updated_or_deleted(client: TestClient):
    owner_headers = client_headers(uuid.uuid4(), "owner")
    stranger_headers = client_headers(uuid.uuid4(), "stranger")

    created = client.post(
        "/subscriptions",
        headers=owner_headers,
        json={"change_type": "replaced", "filters": {"source": ["telegram"]}},
    )
    assert created.status_code == 201
    sub_id = created.json()["subscription_id"]

    # Чужая подписка не видна в списке и по id.
    assert client.get("/subscriptions", headers=stranger_headers).json() == {"subscriptions": []}
    get_resp = client.get(f"/subscriptions/{sub_id}", headers=stranger_headers)
    assert get_resp.status_code == 404
    assert get_resp.json() == {"code": "not_found"}

    # Чужую подписку нельзя изменить и удалить.
    put_resp = client.put(
        f"/subscriptions/{sub_id}",
        headers=stranger_headers,
        json={"change_type": "deleted"},
    )
    assert put_resp.status_code == 404
    assert put_resp.json() == {"code": "not_found"}

    del_resp = client.delete(f"/subscriptions/{sub_id}", headers=stranger_headers)
    assert del_resp.status_code == 404
    assert del_resp.json() == {"code": "not_found"}

    # У владельца подписка не изменилась.
    assert client.get(f"/subscriptions/{sub_id}", headers=owner_headers).json() == created.json()


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"X-Client-Id": str(uuid.uuid4())},
        {"X-Client-Name": "collector"},
        {"X-Client-Id": "not-a-uuid", "X-Client-Name": "collector"},
        {"X-Client-Id": str(uuid.uuid4()), "X-Client-Name": ""},
        {"X-Client-Id": str(uuid.uuid4()), "X-Client-Name": "%FF"},
    ],
)
def test_missing_or_invalid_client_headers_return_422(client: TestClient, headers: dict[str, str]):
    resp = client.get("/subscriptions", headers=headers)
    assert resp.status_code == 422


@pytest.mark.parametrize(
    "source",
    [
        [],
        ["s"] * 33,
        [""],
        ["."],
        [".."],
        ["a..b"],
        ["a/b"],
        ["a\\b"],
        [" chat"],
        ["chat "],
        ["chat\x00"],
        ["chat\x1f"],
        ["chat\x7f"],
        ["chat\U0001f600"],
        ["я" * 128],  # 256 байт > 255
        ["s" * 200] * 11,  # 2210 байт > 2048
    ],
)
def test_invalid_source_is_rejected_with_422(client: TestClient, source: list[str]):
    resp = client.post(
        "/subscriptions",
        headers=client_headers(uuid.uuid4()),
        json={"change_type": "added", "filters": {"source": source}},
    )
    assert resp.status_code == 422


@pytest.mark.parametrize(
    "body",
    [
        {"change_type": "unknown"},
        {
            "change_type": "added",
            "filters": {"client_id": str(uuid.uuid4()), "client_name": "both"},
        },
        {"change_type": "added", "filters": {"client_name": ""}},
        {"change_type": "added", "filters": {"client_name": "   "}},
        {"change_type": "added", "filters": {"client_name": "x" * 129}},
        {"change_type": "added", "filters": {"client_name": "bad\x00name"}},
        {"change_type": "added", "filters": {"client_name": "bad\nname"}},
        {"change_type": "added", "filters": {"extension": "jpg\x00"}},
    ],
)
def test_invalid_subscription_body_is_rejected_with_422(client: TestClient, body: dict):
    resp = client.post(
        "/subscriptions",
        headers=client_headers(uuid.uuid4()),
        json=body,
    )
    assert resp.status_code == 422


def test_metrics_use_route_template_for_subscription_endpoints(client: TestClient):
    headers = client_headers(uuid.uuid4())
    created = client.post("/subscriptions", headers=headers, json={"change_type": "added"})
    sub_id = created.json()["subscription_id"]
    client.get(f"/subscriptions/{sub_id}", headers=headers)

    metrics_body = client.get("/metrics").text
    assert (
        'http_request_duration_seconds_count{endpoint="/subscriptions/{subscription_id}",'
        'method="GET",status="200"}'
    ) in metrics_body
    assert sub_id not in metrics_body


def test_subscription_created_via_api_in_nfd_matches_nfc_event_until_deleted(client: TestClient):
    from subscriptions.matching import ChangeEvent

    subscriber_id = uuid.uuid4()
    actor_id = uuid.uuid4()
    headers = client_headers(subscriber_id)
    nfd_source = [unicodedata.normalize("NFD", "café"), unicodedata.normalize("NFD", "ёлка")]

    created = client.post(
        "/subscriptions",
        headers=headers,
        json={
            "change_type": "added",
            "filters": {"client_id": str(actor_id), "source": nfd_source, "extension": "jpg"},
        },
    )
    assert created.status_code == 201
    sub_id = uuid.UUID(created.json()["subscription_id"])

    event = ChangeEvent.model_validate(
        {
            "format_version": 1,
            "change_type": "added",
            "file_id": str(uuid.uuid4()),
            "operation_id": str(uuid.uuid4()),
            "client_id": str(actor_id),
            "client_name": "collector",
            "metadata": {"system": {"source": ["café", "ёлка", "2026"], "extension": "JPG"}},
        }
    )
    matches = client.app.state.matcher.match(event)
    assert [n.subscription_id for n in matches if n.subscriber_id == subscriber_id] == [sub_id]

    assert client.delete(f"/subscriptions/{sub_id}", headers=headers).status_code == 204
    after_delete = client.app.state.matcher.match(event)
    assert [n for n in after_delete if n.subscriber_id == subscriber_id] == []
