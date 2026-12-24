import uuid
from datetime import UTC, datetime, timedelta
from urllib.parse import unquote

import httpx2 as httpx
import pytest
from conftest import SHA256, TOKEN_KEY, build_client, upload_body
from fake_wrapper import FakeWrapper
from fastapi.testclient import TestClient

from access.metrics import TOKENS_BAD_SIGNATURE
from access.settings import Settings

CHECK = "/ext-authz/transfers/download"


def stored(wrapper: FakeWrapper, name: str = "фото.jpg") -> str:
    """Файл в индексе: его id."""
    file_id = str(uuid.uuid4())
    now = datetime.now(UTC).isoformat()
    wrapper.index_entries.append(
        {
            "file_id": file_id,
            "name": name,
            "extension": name.rpartition(".")[2],
            "metadata_path": f"metadata/telegram/чат/{name}.json",
            "file_path": f"file_storage/telegram/чат/{name}",
            "sha256": SHA256.lower(),
            "added_at": now,
            "modified_at": now,
        }
    )
    return file_id


def create_download(client: TestClient, *file_ids: str) -> dict:
    response = client.post("/downloads", json={"file_ids": list(file_ids)})
    assert response.status_code == 201
    return response.json()


def tokens(answer: dict) -> dict[str, str]:
    return {item["file_id"]: item["download_token"] for item in answer["files"]}


def check(client: TestClient, token: str | None):
    """Запрос проверки токена, каким его шлет gateway: только заголовки."""
    return client.get(CHECK, headers={} if token is None else {"X-Transfer-Token": token})


def test_each_file_gets_its_own_token_and_url(
    client: TestClient, wrapper: FakeWrapper, settings: Settings
):
    first, second = stored(wrapper, "a.jpg"), stored(wrapper, "b.jpg")

    answer = create_download(client, first, second, first)

    issued = tokens(answer)
    assert list(issued) == [first, second]
    assert len(set(issued.values())) == 2
    assert {item["download_url"] for item in answer["files"]} == {settings.download_url}
    operation = wrapper.operations[answer["operation_id"]]
    assert operation["type"] == "download"
    assert operation["state"] == "created"
    assert operation["params"] == {"file_ids": [first, second]}
    deadline = datetime.fromisoformat(answer["expires_at"])
    assert deadline == datetime.fromisoformat(operation["deadline"])
    assert timedelta(minutes=59) < deadline - datetime.now(UTC) <= timedelta(hours=1)
    bound = [{"token": token, "file_id": file_id} for file_id, token in issued.items()]
    assert wrapper.tokens[answer["operation_id"]] == bound


def test_request_with_a_missing_file_is_rejected_with_the_missing_files(
    client: TestClient, wrapper: FakeWrapper
):
    present, missing = stored(wrapper), str(uuid.uuid4())

    response = client.post("/downloads", json={"file_ids": [present, missing]})

    assert response.status_code == 404
    answer = response.json()
    assert answer == {
        "code": "files_not_found",
        "operation_id": answer["operation_id"],
        "file_ids": [missing],
    }
    operation = wrapper.operations[answer["operation_id"]]
    assert operation["type"] == "download"
    assert operation["state"] == "failed"
    assert operation["params"] == {"file_ids": [present, missing]}
    [step] = wrapper.steps[operation["id"]]
    assert step["data"] == {"type": "files_not_found", "file_ids": [missing]}
    assert operation["id"] not in wrapper.tokens


def test_rejection_that_could_not_be_moved_to_failed_keeps_its_reason_step(
    wrapper: FakeWrapper, settings: Settings
):
    """Перевод в «ошибка» не прошел: по шагу задача крайних сроков отличит отказ от
    скачивания, у которого истек ttl."""
    handle = wrapper.handle

    def refuse_transition(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/transition"):
            return httpx.Response(503, json={"code": "storage_unavailable"})
        return handle(request)

    wrapper.handle = refuse_transition
    with build_client(wrapper, settings) as client:
        response = client.post("/downloads", json={"file_ids": [str(uuid.uuid4())]})

    assert response.status_code == 404
    operation = wrapper.operations[response.json()["operation_id"]]
    assert operation["state"] == "created"
    [step] = wrapper.steps[operation["id"]]
    assert step["data"]["type"] == "files_not_found"


@pytest.mark.parametrize("file_ids", [[], ["not-a-uuid"], [str(uuid.uuid4())] * 1001])
def test_invalid_file_list_is_rejected(client: TestClient, wrapper: FakeWrapper, file_ids):
    assert client.post("/downloads", json={"file_ids": file_ids}).status_code == 422
    assert wrapper.operations == {}


def test_download_token_passes_once_and_gives_the_file_path(
    client: TestClient, wrapper: FakeWrapper
):
    file_id = stored(wrapper)
    answer = create_download(client, file_id)

    response = check(client, tokens(answer)[file_id])

    assert response.status_code == 200
    assert response.headers["X-Operation-Id"] == answer["operation_id"]
    assert response.headers["X-Transfer-Action"] == "download"
    assert response.headers["X-Transfer-Path"].isascii()
    assert unquote(response.headers["X-Transfer-Path"]) == "file_storage/telegram/чат/фото.jpg"
    assert response.headers["X-Transfer-File-Id"] == file_id
    assert wrapper.operations[answer["operation_id"]]["state"] == "created"

    again = check(client, tokens(answer)[file_id])
    assert again.status_code == 401
    assert again.json() == {"code": "token_invalid"}


def test_token_of_a_locked_file_passes_after_the_lock_is_released(
    client: TestClient, wrapper: FakeWrapper
):
    file_id = stored(wrapper)
    token = tokens(create_download(client, file_id))[file_id]
    wrapper.locks[file_id] = str(uuid.uuid4())

    locked = check(client, token)
    del wrapper.locks[file_id]

    assert locked.status_code == 409
    assert locked.json() == {"code": "file_locked"}
    assert check(client, token).status_code == 200


def test_token_of_a_deleted_file_is_refused_as_file_not_found(
    client: TestClient, wrapper: FakeWrapper
):
    file_id = stored(wrapper)
    token = tokens(create_download(client, file_id))[file_id]
    wrapper.index_entries.clear()

    response = check(client, token)

    assert response.status_code == 404
    assert response.json() == {"code": "file_not_found"}


@pytest.mark.parametrize("token", [None, "not-a-token", "random.signature"])
def test_token_with_a_wrong_signature_is_rejected_without_the_wrapper(
    client: TestClient, wrapper: FakeWrapper, token: str | None
):
    rejected = TOKENS_BAD_SIGNATURE._value.get()

    response = check(client, token)

    assert response.status_code == 401
    assert wrapper.calls("POST", "/tokens/start-download") == 0
    assert TOKENS_BAD_SIGNATURE._value.get() == rejected + (token is not None)


def test_eleventh_concurrent_transfer_is_rejected_until_one_finishes(
    client: TestClient, wrapper: FakeWrapper
):
    file_ids = [stored(wrapper, f"{number}.jpg") for number in range(11)]
    issued = tokens(create_download(client, *file_ids))
    upload = client.post("/uploads", json=upload_body(client)).json()
    for file_id in file_ids[:10]:
        assert check(client, issued[file_id]).status_code == 200

    download = check(client, issued[file_ids[10]])
    upload_check = client.put(
        "/ext-authz/transfers/upload",
        headers={"X-Transfer-Token": upload["upload_token"], "Content-Length": "3"},
    )

    assert download.status_code == 429
    assert download.json() == {"code": "transfer_limit_reached"}
    assert upload_check.status_code == 429
    assert wrapper.operations[upload["operation_id"]]["state"] == "created"
    # Конец одной передачи освобождает место, отклоненный токен остался действительным.
    wrapper.downloads.popitem()
    assert check(client, issued[file_ids[10]]).status_code == 200


def test_transfer_limit_comes_from_the_settings(wrapper: FakeWrapper):
    settings = Settings(token_key=TOKEN_KEY, max_transfers=1)
    with build_client(wrapper, settings) as client:
        first, second = stored(wrapper, "a.jpg"), stored(wrapper, "b.jpg")
        issued = tokens(create_download(client, first, second))

        assert check(client, issued[first]).status_code == 200
        assert check(client, issued[second]).status_code == 429


def report(client: TestClient, operation_id: str, file_id: str | None, result: str = "completed"):
    """Сообщение обертки о результате передачи файла скачивания."""
    reason = None if result == "completed" else "disconnected"
    body = {"action": "download", "result": result, "reason": reason, "file_id": file_id}
    return client.post(f"/transfers/{operation_id}/result", json=body)


def transfer_steps(wrapper: FakeWrapper, operation_id: str) -> list[tuple[int, str, str]]:
    return [
        (step["number"], step["data"]["file_id"], step["data"]["result"])
        for step in wrapper.steps.get(operation_id, [])
        if step["data"]["type"] == "transfer_result"
    ]


def test_each_transfer_result_is_recorded_and_the_last_one_completes_the_download(
    client: TestClient, wrapper: FakeWrapper
):
    first, second = stored(wrapper, "a.jpg"), stored(wrapper, "b.jpg")
    answer = create_download(client, first, second)
    operation_id = answer["operation_id"]
    for token in tokens(answer).values():
        assert check(client, token).status_code == 200

    assert report(client, operation_id, first).status_code == 204
    assert report(client, operation_id, first, "aborted").status_code == 204
    assert wrapper.operations[operation_id]["state"] == "created"
    assert report(client, operation_id, second, "aborted").status_code == 204

    # Повтор сообщения не меняет записанного; оборванная передача откатом не считается.
    assert transfer_steps(wrapper, operation_id) == [
        (1, first, "completed"),
        (2, second, "aborted"),
    ]
    assert wrapper.steps[operation_id][1]["data"] == {
        "type": "transfer_result",
        "action": "download",
        "file_id": second,
        "result": "aborted",
        "reason": "disconnected",
    }
    assert wrapper.operations[operation_id]["state"] == "completed"
    assert wrapper.downloads == {}


def test_result_after_the_download_completed_changes_nothing(
    client: TestClient, wrapper: FakeWrapper
):
    file_id = stored(wrapper)
    operation_id = create_download(client, file_id)["operation_id"]
    report(client, operation_id, file_id)

    assert report(client, operation_id, file_id, "aborted").status_code == 204

    assert transfer_steps(wrapper, operation_id) == [(1, file_id, "completed")]


def test_result_whose_step_number_was_taken_concurrently_gets_the_next_one(
    wrapper: FakeWrapper, settings: Settings
):
    first, second = stored(wrapper, "a.jpg"), stored(wrapper, "b.jpg")
    handle, steps = wrapper.handle, wrapper.steps

    def other_result_first(request: httpx.Request) -> httpx.Response:
        # Результат второго файла записан между чтением шагов и записью шага первого.
        if request.method == "POST" and request.url.path.endswith("/steps") and not steps:
            operation_id = request.url.path.split("/")[2]
            data = {"type": "transfer_result", "file_id": second, "result": "completed"}
            steps[operation_id] = [{"id": str(uuid.uuid4()), "number": 1, "data": data}]
        return handle(request)

    wrapper.handle = other_result_first
    with build_client(wrapper, settings) as client:
        operation_id = create_download(client, first, second)["operation_id"]
        assert report(client, operation_id, first).status_code == 204

    assert transfer_steps(wrapper, operation_id) == [
        (1, second, "completed"),
        (2, first, "completed"),
    ]
    assert wrapper.operations[operation_id]["state"] == "completed"


def test_download_result_without_its_file_is_rejected(client: TestClient, wrapper: FakeWrapper):
    operation_id = create_download(client, stored(wrapper))["operation_id"]

    assert report(client, operation_id, None).status_code == 422
