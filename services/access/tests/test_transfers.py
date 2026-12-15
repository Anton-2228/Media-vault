import logging
import uuid
from datetime import UTC, datetime, timedelta
from urllib.parse import unquote

import pytest
from conftest import SHA256, RecordingProducer, upload_body
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.metrics import TOKENS_BAD_SIGNATURE
from access.settings import Settings
from access.tokens import TokenSigner

CHECK = "/ext-authz/transfers/upload"


def create_upload(client: TestClient, **overrides) -> tuple[str, str]:
    """Операция загрузки в `created`: id операции и токен."""
    response = client.post("/uploads", json=upload_body(client, **overrides))
    assert response.status_code == 201
    return response.json()["operation_id"], response.json()["upload_token"]


def check(client: TestClient, token: str | bytes | None, content_length: int | None = 3):
    """Запрос проверки токена, каким его шлет gateway: только заголовки, без тела."""
    headers = {} if token is None else {"X-Transfer-Token": token}
    request = client.build_request("PUT", CHECK, headers=headers)
    # Без тела клиент сам ставит Content-Length: 0, а здесь он заявленный или его нет.
    del request.headers["Content-Length"]
    if content_length is not None:
        request.headers["Content-Length"] = str(content_length)
    return client.send(request)


def uploading(client: TestClient) -> str:
    operation_id, token = create_upload(client)
    assert check(client, token).status_code == 200
    return operation_id


def report(client: TestClient, operation_id: str, result: str, reason: str | None = None):
    body = {"action": "upload", "result": result, "reason": reason}
    return client.post(f"/transfers/{operation_id}/result", json=body)


@pytest.mark.parametrize(
    "token",
    [
        "not-a-token",
        TokenSigner(b"another-key-another-key-another-key").issue(),
        "",
        # Заголовок с не-ASCII байтами приходит строкой в latin-1.
        "подпись.неверная".encode(),
    ],
)
def test_token_with_a_wrong_signature_is_rejected_without_the_wrapper(
    client: TestClient, wrapper: FakeWrapper, token: str | bytes
):
    create_upload(client)
    rejected = TOKENS_BAD_SIGNATURE._value.get()

    response = check(client, token)

    assert response.status_code == 401
    assert response.json() == {"code": "token_invalid"}
    assert wrapper.calls("POST", "/tokens/start-upload") == 0
    assert TOKENS_BAD_SIGNATURE._value.get() == rejected + 1


def test_request_without_a_token_is_rejected(client: TestClient, wrapper: FakeWrapper):
    assert check(client, None).status_code == 401
    assert wrapper.calls("POST", "/tokens/start-upload") == 0


def test_token_passes_once_and_gives_the_transfer_parameters_of_the_operation(
    client: TestClient, wrapper: FakeWrapper
):
    operation_id, token = create_upload(client)

    response = check(client, token)

    assert response.status_code == 200
    params = wrapper.operations[operation_id]["params"]
    assert response.headers["X-Operation-Id"] == operation_id
    assert response.headers["X-Transfer-Action"] == "upload"
    assert response.headers["X-Transfer-Path"].isascii()
    assert unquote(response.headers["X-Transfer-Path"]) == f"temp/{operation_id}/фото.jpg"
    assert response.headers["X-Transfer-Path"] != params["temp_path"]
    assert response.headers["X-Transfer-Size"] == "3"
    assert response.headers["X-Transfer-Sha256"] == SHA256.lower()

    operation = wrapper.operations[operation_id]
    assert operation["state"] == "uploading"
    deadline = datetime.fromisoformat(operation["deadline"])
    assert timedelta(hours=5, minutes=59) < deadline - datetime.now(UTC) <= timedelta(hours=6)

    again = check(client, token)
    assert again.status_code == 401
    assert again.json() == {"code": "token_invalid"}


def test_content_length_larger_than_allowed_is_rejected_before_the_token_is_used(
    client: TestClient, wrapper: FakeWrapper, settings: Settings
):
    operation_id, token = create_upload(client)

    too_large = check(client, token, settings.max_file_size + 1)
    without_length = check(client, token, None)

    assert too_large.status_code == 413
    assert too_large.json() == {"code": "content_too_large"}
    assert without_length.status_code == 411
    assert wrapper.calls("POST", "/tokens/start-upload") == 0
    assert wrapper.operations[operation_id]["state"] == "created"
    assert check(client, token, settings.max_file_size).status_code == 200


def test_replaced_token_is_rejected(client: TestClient):
    body = upload_body(client)
    first = client.post("/uploads", json=body).json()["upload_token"]
    second = client.post("/uploads", json=body).json()["upload_token"]

    assert check(client, first).status_code == 401
    assert check(client, second).status_code == 200


def test_unavailable_wrapper_gives_storage_unavailable(client: TestClient, wrapper: FakeWrapper):
    _, token = create_upload(client)
    wrapper.unavailable = True

    response = check(client, token)

    assert response.status_code == 503
    assert response.json() == {"code": "storage_unavailable"}


def test_completed_transfer_moves_the_operation_to_processing_and_sends_one_job(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer
):
    operation_id = uploading(client)

    assert report(client, operation_id, "completed").status_code == 204

    assert wrapper.operations[operation_id]["state"] == "processing"
    [step] = wrapper.steps[operation_id]
    assert step["number"] == 1
    assert step["data"] == {
        "type": "transfer_result",
        "action": "upload",
        "result": "completed",
        "reason": None,
    }
    assert producer.messages == [
        (
            "processing-jobs",
            uuid.UUID(operation_id),
            {"format_version": 1, "operation_id": operation_id, "state": "processing"},
        )
    ]


def test_aborted_transfer_is_rolled_back_without_a_rollback_job(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer
):
    operation_id = uploading(client)

    assert report(client, operation_id, "aborted", "hash_mismatch").status_code == 204

    # Оборванная передача следов в хранилище не оставляет: сервису обработки отменять нечего.
    assert wrapper.operations[operation_id]["state"] == "rolled_back"
    assert wrapper.reservations == {} and wrapper.locks == {}
    [step] = wrapper.steps[operation_id]
    assert step["data"]["result"] == "aborted"
    assert step["data"]["reason"] == "hash_mismatch"
    assert producer.messages == []


@pytest.mark.parametrize("repeat", ["completed", "aborted"])
def test_repeated_result_of_the_same_transfer_changes_nothing(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer, repeat: str
):
    operation_id = uploading(client)
    report(client, operation_id, "completed")
    operation = dict(wrapper.operations[operation_id])

    assert report(client, operation_id, repeat).status_code == 204

    assert wrapper.operations[operation_id] == operation
    assert len(wrapper.steps[operation_id]) == 1
    assert len(producer.messages) == 1


def test_result_recorded_before_a_crash_is_finished_by_the_repeated_message(
    client: TestClient, wrapper: FakeWrapper, producer: RecordingProducer
):
    operation_id = uploading(client)
    # Сервис доступа записал шаг и упал до перевода: операция все еще в `uploading`.
    data = {"type": "transfer_result", "action": "upload", "result": "aborted", "reason": None}
    wrapper.steps[operation_id] = [{"id": str(uuid.uuid4()), "number": 1, "data": data}]

    assert report(client, operation_id, "completed").status_code == 204

    # Записанный результат — истина, второй шаг не появился.
    assert wrapper.operations[operation_id]["state"] == "rolled_back"
    assert len(wrapper.steps[operation_id]) == 1
    assert producer.messages == []


def test_job_that_kafka_did_not_accept_leaves_the_operation_in_processing(
    client: TestClient,
    wrapper: FakeWrapper,
    producer: RecordingProducer,
    caplog: pytest.LogCaptureFixture,
):
    operation_id = uploading(client)
    producer.down = True

    assert report(client, operation_id, "completed").status_code == 204

    assert wrapper.operations[operation_id]["state"] == "processing"
    assert any(
        record.levelno == logging.ERROR and record.message == "job not sent to kafka"
        for record in caplog.records
    )


def test_result_for_an_unknown_operation_is_not_found(client: TestClient):
    assert report(client, str(uuid.uuid4()), "completed").status_code == 404
