import uuid
from collections.abc import Callable

import httpx2 as httpx
import pytest

from access.wrapper_client import (
    HttpWrapperClient,
    OperationNotFoundError,
    WrapperRefusedError,
    WrapperUnavailableError,
)

OPERATION = {
    "id": str(uuid.uuid4()),
    "type": "upload",
    "state": "uploading",
    "version": 2,
    "params": {},
    "client_id": str(uuid.uuid4()),
    "client_name": "collector",
    "deadline": "2030-01-01T00:00:00Z",
    "state_changed_at": "2029-12-31T23:59:00Z",
}


def wrapper(answer: Callable[[httpx.Request], httpx.Response]) -> HttpWrapperClient:
    return HttpWrapperClient(
        httpx.Client(base_url="http://wrapper:8000", transport=httpx.MockTransport(answer))
    )


def raising(error: Exception) -> Callable[[httpx.Request], httpx.Response]:
    def answer(request: httpx.Request) -> httpx.Response:
        raise error

    return answer


def test_refusal_carries_the_reason_and_the_actual_operation():
    def answer(request: httpx.Request) -> httpx.Response:
        body = {"code": "refused", "reason": "state_mismatch", "operation": OPERATION}
        return httpx.Response(409, json=body)

    with pytest.raises(WrapperRefusedError) as refusal:
        wrapper(answer).replace_tokens(uuid.uuid4(), ["token"])

    assert refusal.value.reason == "state_mismatch"
    assert refusal.value.operation is not None
    assert refusal.value.operation.state == "uploading"


@pytest.mark.parametrize(
    "answer",
    [
        lambda request: httpx.Response(503, json={"code": "storage_unavailable"}),
        lambda request: httpx.Response(502),
        raising(httpx.ConnectError("connection refused")),
        raising(httpx.ReadTimeout("timed out")),
    ],
)
def test_unavailability_is_not_a_refusal(answer: Callable[[httpx.Request], httpx.Response]):
    with pytest.raises(WrapperUnavailableError):
        wrapper(answer).get_operation(uuid.uuid4())


def test_missing_operation_is_not_found():
    with pytest.raises(OperationNotFoundError):
        wrapper(lambda request: httpx.Response(404, json={"code": "not_found"})).get_operation(
            uuid.uuid4()
        )


def test_unexpected_answer_is_an_error_of_the_caller():
    with pytest.raises(httpx.HTTPStatusError):
        wrapper(lambda request: httpx.Response(422, json={"detail": []})).get_operation(
            uuid.uuid4()
        )
