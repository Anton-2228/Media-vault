"""Сквозной сценарий скачивания (подшаг 3.2в): загрузить файл и скачать его."""

import hashlib

from conftest import Gateway, Wrapper
from test_upload import CONTENT, SHA256, unique_source, upload_body


def test_download(gateway: Gateway, wrapper: Wrapper) -> None:
    operation_id = gateway.issue_id()
    source = unique_source()
    created = gateway.post("/uploads", json=upload_body(operation_id, source))
    assert created.status_code == 201, created.text
    assert gateway.upload(created.json()["upload_token"], CONTENT).status_code == 204
    assert gateway.wait_until_final(operation_id) == "completed"
    path = "/".join([*source, "фото.jpg"])
    file_id = wrapper.read_json(f"metadata/{path}.json")["system"]["file_id"]

    answer = gateway.post("/downloads", json={"file_ids": [file_id]})
    assert answer.status_code == 201, answer.text
    [issued] = answer.json()["files"]
    response = gateway.download(issued["download_token"])

    assert response.status_code == 200, response.text
    assert hashlib.sha256(response.content).hexdigest() == SHA256
    download_id = answer.json()["operation_id"]
    # Результат по единственному токену получен: операция завершена, файл в ней переданным.
    assert gateway.wait_until_final(download_id) == "completed"
    assert [step["data"] for step in wrapper.steps(download_id)] == [
        {
            "type": "transfer_result",
            "action": "download",
            "file_id": file_id,
            "result": "completed",
            "reason": None,
        }
    ]
    # Токен скачивания действует один раз.
    assert gateway.download(issued["download_token"]).status_code == 401
