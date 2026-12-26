import hashlib
import json
import threading
from collections.abc import Callable

import httpx2 as httpx


def _refused(reason: str) -> httpx.Response:
    return httpx.Response(409, json={"code": "refused", "reason": reason, "operation": None})


def _storage_refused(reason: str) -> httpx.Response:
    return httpx.Response(409, json={"code": "storage_refused", "reason": reason})


class FakeWrapper:
    """Заглушка сервиса-обертки: те эндпоинты контракта из ее README.md, которыми пользуется
    сервис обработки, с базой знаний и хранилищем в памяти. Каждый запрос выполняется под одной
    блокировкой, как транзакция обертки; отказ ничего не меняет."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.operations: dict[str, dict] = {}
        self.steps: dict[str, list[dict]] = {}
        self.files: dict[str, bytes] = {}
        self.index: dict[str, dict] = {}
        self.history: dict[str, list[dict]] = {}
        self.rebuilding = False
        self.requests: list[tuple[str, str]] = []
        # Хранилище недоступно: на любой запрос 503.
        self.unavailable = False
        # Номер запроса (с нуля), на который ответить 503.
        self.fail_at: int | None = None
        # С `fail_at`: сначала выполнить запрос, потом ответить 503 — обрыв ответа после
        # коммита.
        self.lose_response = False
        # Вызывается после выполненного запроса, вне блокировки.
        self.after: Callable[[str, str], None] | None = None

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        with self.lock:
            number = len(self.requests)
            self.requests.append((request.method, path))
            failed = self.unavailable or number == self.fail_at
            if failed and not (self.lose_response and number == self.fail_at):
                return httpx.Response(503, json={"code": "storage_unavailable"})
            response = self._route(request.method, path.split("/")[1:], body)
        if self.after is not None:
            self.after(request.method, path)
        if failed:
            return httpx.Response(503, json={"code": "storage_unavailable"})
        return response

    def _route(self, method: str, path: list[str], body: dict | None) -> httpx.Response:
        match method, path:
            case "POST", ["storage", "file-info"]:
                return self._file_info(body)
            case "POST", ["storage", "read"]:
                if body["path"] not in self.files:
                    return _storage_refused("path_not_found")
                return httpx.Response(200, content=self.files[body["path"]])
            case "GET", ["storage", "metadata-files"]:
                paths = sorted(
                    path
                    for path in self.files
                    if path.startswith("metadata/") and path.endswith(".json")
                )
                return httpx.Response(200, json={"paths": paths})
            case "GET", ["index", "status"]:
                return httpx.Response(200, json=self._index_status())
            case "POST", ["index", "rebuild", "start"]:
                self.rebuilding = True
                if body and body.get("clear"):
                    self.index.clear()
                    self.history.clear()
                return httpx.Response(200, json=self._index_status())
            case "POST", ["index", "rebuild", "finish"]:
                self.rebuilding = False
                return httpx.Response(200, json=self._index_status())
            case "POST", ["index", "clear"]:
                self.index.clear()
                self.history.clear()
                return httpx.Response(204)
            case "POST", ["index", "entries"]:
                return self._create_index_entry(body)
            case "POST", ["index", "search"]:
                found = [self.index[id] for id in body["file_ids"] if id in self.index]
                return httpx.Response(200, json={"entries": found, "more": False})
            case _, ["operations", operation_id, *_] if operation_id not in self.operations:
                return httpx.Response(404, json={"code": "not_found"})
            case "GET", ["operations", operation_id]:
                return httpx.Response(200, json=self.operations[operation_id])
            case "GET", ["operations", operation_id, "steps"]:
                return httpx.Response(200, json=self.steps[operation_id])
            case "POST", ["operations", operation_id, "steps"]:
                refusal = self._add_step(operation_id, body)
                return refusal if refusal is not None else self._append(operation_id, body)
            case "POST", ["operations", operation_id, "transition"]:
                return self._transition(operation_id, body)
            case "POST", ["operations", operation_id, "files", action]:
                return self._file_action(operation_id, action, body)
            case "POST", ["operations", operation_id, "clean-trash"]:
                if self.operations[operation_id]["state"] != "completed":
                    return _refused("state_mismatch")
                self._delete_directory(f"trash/{operation_id}")
                return httpx.Response(204)
            case "POST", ["operations", operation_id, "index-entries"]:
                return self._set_index_entry(operation_id, body)
            case "POST", ["operations", operation_id, "index-entries", "delete"]:
                refusal = self._add_step(operation_id, body["step"])
                if refusal is not None:
                    return refusal
                self.index.pop(body["file_id"], None)
                self.history.pop(body["file_id"], None)
                return self._append(operation_id, body["step"])
        return httpx.Response(404, json={"code": "not_found"})

    def _add_step(self, operation_id: str, step: dict) -> httpx.Response | None:
        """Проверка примитива 3: отказ, повтор записанного шага (200) или None — можно писать."""
        steps = self.steps[operation_id]
        same_id = [recorded for recorded in steps if recorded["id"] == step["id"]]
        if same_id:
            if same_id[0]["number"] != step["number"]:
                return _refused("step_id_taken")
            return httpx.Response(200, json=same_id[0])
        if self.operations[operation_id]["state"] != step["expected_state"]:
            return _refused("state_mismatch")
        if step["number"] != len(steps) + 1:
            return _refused("number_not_next")
        return None

    def _append(self, operation_id: str, step: dict) -> httpx.Response:
        recorded = {"id": step["id"], "number": step["number"], "data": step["data"]}
        self.steps[operation_id].append(recorded)
        return httpx.Response(201, json=recorded)

    def _transition(self, operation_id: str, body: dict) -> httpx.Response:
        operation = self.operations[operation_id]
        if operation["state"] != body["expected_state"]:
            return _refused("state_mismatch")
        if operation["version"] != body["expected_version"]:
            return _refused("version_mismatch")
        operation["state"] = body["new_state"]
        operation["version"] += 1
        return httpx.Response(200, json=operation)

    def _file_action(self, operation_id: str, action: str, body: dict) -> httpx.Response:
        if self.operations[operation_id]["state"] != body["expected_state"]:
            return _refused("state_mismatch")
        if body["step_number"] != len(self.steps[operation_id]) + 1:
            return _refused("number_not_next")
        match action:
            case "move":
                if body["source"] not in self.files:
                    return _storage_refused("path_not_found")
                if body["target"] in self.files:
                    return _storage_refused("path_exists")
                self.files[body["target"]] = self.files.pop(body["source"])
            case "write-json" if self._through_a_file(body["path"]):
                return _storage_refused("invalid_path")
            case "write-json":
                # Как у обертки: отступ в два пробела, не-ASCII без экранирования.
                content = json.dumps(body["content"], ensure_ascii=False, indent=2)
                self.files[body["path"]] = content.encode()
            case "delete":
                self.files.pop(body["path"], None)
            case "delete-directory":
                self._delete_directory(body["path"])
        return httpx.Response(204)

    def _delete_directory(self, path: str) -> None:
        for file in [file for file in self.files if file.startswith(f"{path}/")]:
            del self.files[file]

    def _index_status(self) -> dict:
        return {"empty": not self.index, "rebuilding": self.rebuilding}

    def _create_index_entry(self, body: dict) -> httpx.Response:
        entry = body["entry"]
        existing = self.index.get(entry["file_id"])
        if existing is not None:
            if (existing["source"], existing["name"]) != (entry["source"], entry["name"]):
                return _refused("name_taken")
            return httpx.Response(200, json=existing)
        for other in self.index.values():
            if (other["source"], other["name"]) == (entry["source"], entry["name"]):
                return _refused("name_taken")
        self.index[entry["file_id"]] = entry
        self.history[entry["file_id"]] = body["history"]
        return httpx.Response(201, json=entry)

    def _set_index_entry(self, operation_id: str, body: dict) -> httpx.Response:
        refusal = self._add_step(operation_id, body["step"])
        if refusal is not None:
            return refusal
        entry = body["entry"]
        for other in self.index.values():
            if (other["source"], other["name"]) == (entry["source"], entry["name"]) and other[
                "file_id"
            ] != entry["file_id"]:
                return _refused("name_taken")
        self.index[entry["file_id"]] = entry
        self.history[entry["file_id"]] = body["history"]
        return self._append(operation_id, body["step"])

    def _through_a_file(self, path: str) -> bool:
        """Путь проходит через файл, как через директорию: хранилище отказывает в любом вызове."""
        return any(path.startswith(f"{file}/") for file in self.files)

    def _file_info(self, body: dict) -> httpx.Response:
        if self._through_a_file(body["path"]):
            return _storage_refused("invalid_path")
        content = self.files.get(body["path"])
        if content is None:
            return httpx.Response(200, json={"exists": False, "size": None, "sha256": None})
        sha256 = hashlib.sha256(content).hexdigest() if body["sha256"] else None
        return httpx.Response(200, json={"exists": True, "size": len(content), "sha256": sha256})
