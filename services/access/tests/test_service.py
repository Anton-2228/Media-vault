import json
import logging
import uuid

import pytest
from fastapi.testclient import TestClient

from access.logs import JsonFormatter


def test_metrics_count_requests_by_route_template_and_status(client: TestClient):
    operation_id = str(uuid.uuid4())
    client.get(f"/operations/{operation_id}")

    metrics = client.get("/metrics").text

    assert (
        'http_request_duration_seconds_count{endpoint="/operations/{operation_id}",'
        'method="GET",status="404"}'
    ) in metrics
    assert operation_id not in metrics


def test_log_record_is_json_with_the_operation_id():
    record = logging.makeLogRecord(
        {"name": "access", "levelname": "INFO", "msg": "upload %s", "args": ("created",)}
        | {"operation_id": "6f1c", "client_id": "9a2e"}
    )

    entry = json.loads(JsonFormatter().format(record))

    assert entry["message"] == "upload created"
    assert entry["operation_id"] == "6f1c"
    assert entry["client_id"] == "9a2e"


def test_tokens_do_not_reach_the_logs(client: TestClient, caplog: pytest.LogCaptureFixture):
    operation_id = client.post("/operation-ids").json()["operation_id"]
    body = {
        "operation_id": operation_id,
        "source": ["telegram"],
        "name": "photo.jpg",
        "keep_name": True,
        "size": 1,
        "sha256": "ab" * 32,
    }
    with caplog.at_level(logging.DEBUG):
        token = client.post("/uploads", json=body).json()["upload_token"]

    assert token
    assert any(record.message == "upload operation created" for record in caplog.records)
    assert all(token not in JsonFormatter().format(record) for record in caplog.records)
