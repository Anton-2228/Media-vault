import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import httpx2 as httpx


def _refused(reason: str, operation: dict | None, conflicts: dict | None = None) -> httpx.Response:
    body = {"code": "refused", "reason": reason, "operation": operation}
    if conflicts is not None:
        body["conflicts"] = conflicts
    return httpx.Response(409, json=body)


class FakeWrapper:
    """Заглушка сервиса-обертки: те эндпоинты контракта из ее README.md, которыми пользуется
    сервис доступа, с состоянием в памяти. Отказ примитива ничего не меняет, как и транзакция
    обертки, которая при отказе откатывается."""

    def __init__(self) -> None:
        self.issued: dict[str, dict] = {}
        self.operations: dict[str, dict] = {}
        self.reservations: dict[tuple[str, str], str] = {}
        self.locks: dict[str, str] = {}
        # Имена файлов, которые уже лежат в хранилище: (источник через «/», имя).
        self.index: set[tuple[str, str]] = set()
        # Неизрасходованные токены операции, как их прислал примитив 9: строка — токен
        # загрузки, объект `{"token", "file_id"}` — токен скачивания.
        self.tokens: dict[str, list[str | dict]] = {}
        # Израсходованные токены скачивания, передача по которым идет: токен — id операции.
        self.downloads: dict[str, str] = {}
        self.steps: dict[str, list[dict]] = {}
        # Файлы хранилища, которые читает сервис доступа: путь — содержимое.
        self.files: dict[str, bytes] = {}
        # Чтение этих путей отвечает «хранилище недоступно».
        self.unreadable: set[str] = set()
        # Индексные записи для поиска: поля `IndexEntry` сервиса доступа и что угодно еще.
        self.index_entries: list[dict] = []
        # Вызываются при чтении пути, до ответа: так тест вклинивается между чтениями.
        self.read_hooks: dict[str, Callable[[], None]] = {}
        # Ответы списка источников по источнику; для остальных источника нет.
        self.listings: dict[str | None, list[dict]] = {}
        self.requests: list[httpx.Request] = []
        self.unavailable = False
        self.rebuilding = False
        # Вызывается до ответа на каждый запрос: так тест вклинивается в ход действия. Ответ
        # хука, если он есть, заменяет ответ заглушки.
        self.before_request: Callable[[httpx.Request], httpx.Response | None] = lambda _: None

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if (response := self.before_request(request)) is not None:
            return response
        if self.unavailable:
            return httpx.Response(503, json={"code": "storage_unavailable"})
        body = json.loads(request.content) if request.content else None
        match request.method, request.url.path.split("/")[1:]:
            case "POST", ["issued-ids"]:
                return self._issue(body)
            case "POST", ["issued-ids", "delete-expired"]:
                return self._delete_expired()
            case "POST", ["operations"]:
                return self._create(body)
            case "POST", ["operations", "select"]:
                return self._select(body)
            case "POST", ["operations", operation_id, "service-fields"] if (
                operation_id in self.operations
            ):
                return self._set_service_fields(operation_id, body)
            case "PUT", ["operations", operation_id, "tokens"]:
                return self._replace_tokens(operation_id, body["tokens"])
            case "POST", ["tokens", "start-upload"]:
                return self._start_upload(body)
            case "POST", ["tokens", "start-download"]:
                return self._start_download(body)
            case "GET", ["operations", operation_id] if operation_id in self.operations:
                return httpx.Response(200, json=self.operations[operation_id])
            case "GET", ["operations", operation_id, "steps"] if operation_id in self.operations:
                return httpx.Response(200, json=self.steps.get(operation_id, []))
            case "POST", ["operations", operation_id, "steps"] if operation_id in self.operations:
                return self._add_step(operation_id, body)
            case "POST", ["operations", operation_id, "transition"] if (
                operation_id in self.operations
            ):
                return self._transition(operation_id, body)
            case "POST", ["operations", operation_id, "complete" | "roll-back" as action] if (
                operation_id in self.operations
            ):
                return self._finish(operation_id, action, body)
            case "POST", ["storage", "clean-leftovers"]:
                # Сколько удалено, заглушке все равно: хранилища у нее нет. Лишнее поле —
                # проверка, что клиент игнорирует незнакомые поля.
                cleaned = {"partial_files": 1, "temp_directories": 2, "other": 3}
                return httpx.Response(200, json=cleaned)
            case "POST", ["index", "search"]:
                return self._search(body)
            case "POST", ["file-locks", "check"]:
                locked = [file_id for file_id in body["file_ids"] if file_id in self.locks]
                return httpx.Response(200, json={"locked": locked})
            case "POST", ["index", "sources"]:
                sources = self.listings.get(body["source"])
                listing = {"exists": sources is not None, "sources": sources or []}
                return httpx.Response(200, json=listing)
            case "GET", ["index", "status"]:
                return httpx.Response(
                    200, json={"empty": not self.index_entries, "rebuilding": self.rebuilding}
                )
            case "POST", ["storage", "file-info"]:
                return httpx.Response(200, json={"exists": body["path"] in self.files})
            case "POST", ["storage", "read"]:
                self.read_hooks.get(body["path"], lambda: None)()
                if body["path"] in self.unreadable:
                    return httpx.Response(503, json={"code": "storage_unavailable"})
                if body["path"] not in self.files:
                    return httpx.Response(
                        409, json={"code": "storage_refused", "reason": "path_not_found"}
                    )
                return httpx.Response(200, content=self.files[body["path"]])
        return httpx.Response(404, json={"code": "not_found"})

    def calls(self, method: str, path: str) -> int:
        return sum(1 for r in self.requests if (r.method, r.url.path) == (method, path))

    def _issue(self, body: dict) -> httpx.Response:
        issued = self.issued.setdefault(body["id"], body)
        if issued["client_id"] != body["client_id"]:
            return _refused("id_taken", None)
        return httpx.Response(201, json=issued)

    def _delete_expired(self) -> httpx.Response:
        now = datetime.now(UTC)
        expired = [
            key
            for key, issued in self.issued.items()
            if datetime.fromisoformat(issued["expires_at"]) <= now
        ]
        for key in expired:
            del self.issued[key]
        return httpx.Response(200, json={"deleted": len(expired)})

    def _create(self, body: dict) -> httpx.Response:
        if self.rebuilding:
            return _refused("index_rebuilding", None)
        existing = self.operations.get(body["id"])
        if existing is not None:
            if existing["client_id"] != body["client_id"]:
                return _refused("id_taken", None)
            return httpx.Response(200, json=existing)

        # Операции чтения создаются без выданного id.
        mutating = body["type"] in {"upload", "replace", "metadata_change", "delete"}
        issued = self.issued.get(body["id"])
        if mutating and (
            issued is None
            or issued["client_id"] != body["client_id"]
            or datetime.fromisoformat(issued["expires_at"]) <= datetime.now(UTC)
        ):
            return _refused("id_not_issued", None)

        names = [(name["source"], name["name"]) for name in body["reserve_names"]]
        taken = [name for name in names if name in self.reservations or name in self.index]
        existing = body.get("lock_existing_files", [])
        files = body["lock_new_files"] + existing
        locked = [file_id for file_id in files if file_id in self.locks]
        indexed = {entry["file_id"] for entry in self.index_entries}
        not_found = [file_id for file_id in existing if file_id not in indexed]
        if body.get("reserve_existing_names"):
            # Имена удаляемых файлов — из индекса, и по индексу они не проверяются.
            paths = [e["file_path"] for e in self.index_entries if e["file_id"] in existing]
            own = [tuple(path.split("/", 1)[1].rsplit("/", 1)) for path in paths]
            taken += [name for name in own if name in self.reservations]
            names += own
        if taken or locked or not_found:
            conflicts = {
                "names_taken": [{"source": source, "name": name} for source, name in taken],
                "files_locked": locked,
                "files_not_found": not_found,
            }
            return _refused("conflicts", None, conflicts)

        self.issued.pop(body["id"], None)
        now = datetime.now(UTC).isoformat()
        operation = {
            key: body[key]
            for key in ("id", "type", "params", "client_id", "client_name", "deadline")
        } | {
            "state": "created",
            "version": 1,
            "state_changed_at": now,
            "attempts": 0,
            "resends": 0,
            "next_attempt_at": None,
            "trash_cleaned": False,
            "created_at": now,
        }
        self.operations[body["id"]] = operation
        self.reservations |= {name: body["id"] for name in names}
        self.locks |= {file_id: body["id"] for file_id in files}
        return httpx.Response(201, json=operation)

    def _search(self, body: dict) -> httpx.Response:
        """Поиск по id файлов и страница после позиции. Остальные фильтры проверяют тесты
        обертки, здесь важно только, что сервис доступа их передал."""

        def position(entry: dict) -> tuple:
            return datetime.fromisoformat(entry["added_at"]), entry["file_id"]

        file_ids = body.get("file_ids")
        found = sorted(
            (e for e in self.index_entries if file_ids is None or e["file_id"] in file_ids),
            key=position,
        )
        if body.get("after") is not None:
            found = [entry for entry in found if position(entry) > position(body["after"])]
        limit = body["limit"]
        return httpx.Response(200, json={"entries": found[:limit], "more": len(found) > limit})

    def _replace_tokens(self, operation_id: str, tokens: list[str | dict]) -> httpx.Response:
        operation = self.operations.get(operation_id)
        if operation is None:
            return httpx.Response(404, json={"code": "not_found"})
        if operation["state"] != "created":
            return _refused("state_mismatch", operation)
        self.tokens[operation_id] = tokens
        return httpx.Response(204)

    def _start_upload(self, body: dict) -> httpx.Response:
        operation_id = next(
            (key for key, tokens in self.tokens.items() if body["token"] in tokens), None
        )
        if operation_id is None:
            return _refused("token_not_found", None)
        operation = self.operations[operation_id]
        # Отказ токен не расходует: он остается до отката операции.
        if operation["state"] != "created":
            return _refused("state_mismatch", operation)
        if self._limit_reached(operation, body.get("limit")):
            return _refused("transfer_limit_reached", operation)
        self.tokens[operation_id].remove(body["token"])
        _move(operation, "uploading")
        operation["deadline"] = body["deadline"]
        return httpx.Response(200, json=operation)

    def _start_download(self, body: dict) -> httpx.Response:
        """Примитив 12. Отказ токен не расходует."""
        found = next(
            (
                (key, item)
                for key, tokens in self.tokens.items()
                for item in tokens
                if isinstance(item, dict) and item["token"] == body["token"]
            ),
            None,
        )
        if found is None:
            return _refused("token_not_found", None)
        operation_id, item = found
        operation = self.operations[operation_id]
        if operation["state"] != "created":
            return _refused("state_mismatch", operation)
        entry = next((e for e in self.index_entries if e["file_id"] == item["file_id"]), None)
        if item["file_id"] in self.locks:
            return _refused("file_locked", operation)
        if entry is None:
            return _refused("file_not_found", operation)
        if self._limit_reached(operation, body["limit"]):
            return _refused("transfer_limit_reached", operation)
        self.tokens[operation_id].remove(item)
        self.downloads[body["token"]] = operation_id
        started = {"operation": operation, "file_id": item["file_id"]}
        return httpx.Response(200, json=started | {"file_path": entry["file_path"]})

    def _limit_reached(self, operation: dict, limit: int | None) -> bool:
        """Идут ли у сервиса-пользователя операции уже `limit` передач: загрузки в `uploading`
        и израсходованные токены скачивания."""
        if limit is None:
            return False
        client = operation["client_id"]
        mine = {key for key, o in self.operations.items() if o["client_id"] == client}
        uploads = sum(1 for key in mine if self.operations[key]["state"] == "uploading")
        downloads = sum(1 for key in self.downloads.values() if key in mine)
        return uploads + downloads >= limit

    def _add_step(self, operation_id: str, body: dict) -> httpx.Response:
        operation = self.operations[operation_id]
        steps = self.steps.setdefault(operation_id, [])
        recorded = next((step for step in steps if step["id"] == body["id"]), None)
        if recorded is not None:
            if recorded["number"] == body["number"]:
                return httpx.Response(200, json=recorded)
            return _refused("step_id_taken", operation)
        if operation["state"] != body["expected_state"]:
            return _refused("state_mismatch", operation)
        if body["number"] != len(steps) + 1:
            return _refused("number_not_next", operation)
        step = {key: body[key] for key in ("id", "number", "data")} | {
            "operation_id": operation_id,
            "created_at": datetime.now(UTC).isoformat(),
        }
        steps.append(step)
        return httpx.Response(201, json=step)

    def _transition(self, operation_id: str, body: dict) -> httpx.Response:
        operation = self.operations[operation_id]
        if operation["state"] != body["expected_state"]:
            return _refused("state_mismatch", operation)
        if operation["version"] != body["expected_version"]:
            return _refused("version_mismatch", operation)
        _move(operation, body["new_state"])
        return httpx.Response(200, json=operation)

    def _finish(self, operation_id: str, action: str, body: dict) -> httpx.Response:
        """Примитивы 5 и 6: перевод со снятием резервирований и блокировок и аннулированием
        токенов, в том числе израсходованных токенов скачивания."""
        operation = self.operations[operation_id]
        if operation["state"] != body["expected_state"]:
            return _refused("state_mismatch", operation)
        if operation["version"] != body["expected_version"]:
            return _refused("version_mismatch", operation)
        self.reservations = {k: v for k, v in self.reservations.items() if v != operation_id}
        self.locks = {k: v for k, v in self.locks.items() if v != operation_id}
        self.tokens.pop(operation_id, None)
        self.downloads = {k: v for k, v in self.downloads.items() if v != operation_id}
        _move(operation, "completed" if action == "complete" else "rolled_back")
        return httpx.Response(200, json=operation)

    def _set_service_fields(self, operation_id: str, body: dict) -> httpx.Response:
        operation = self.operations[operation_id]
        if operation["state"] != body["expected_state"]:
            return _refused("state_mismatch", operation)
        operation |= body["fields"]
        return httpx.Response(200, json=operation)

    def _select(self, body: dict) -> httpx.Response:
        """Выборка по условиям из README.md обертки, время — по часам теста."""
        now = datetime.now(UTC)

        def ago(operation: dict, seconds: float) -> bool:
            changed = datetime.fromisoformat(operation["state_changed_at"])
            return changed + timedelta(seconds=seconds) <= now

        def matches(operation: dict) -> bool:
            if operation["state"] not in body["states"]:
                return False
            if body.get("types") is not None and operation["type"] not in body["types"]:
                return False
            if body.get("deadline_passed") and datetime.fromisoformat(operation["deadline"]) > now:
                return False
            if body.get("in_state_for") is not None and not ago(operation, body["in_state_for"]):
                return False
            if body.get("attempt_due_after") is not None:
                next_attempt = operation.get("next_attempt_at")
                if next_attempt is None:
                    if not ago(operation, body["attempt_due_after"]):
                        return False
                elif datetime.fromisoformat(next_attempt) > now:
                    return False
            trash_cleaned = body.get("trash_cleaned")
            return trash_cleaned is None or operation.get("trash_cleaned") == trash_cleaned

        found = sorted(
            (operation for operation in self.operations.values() if matches(operation)),
            key=lambda operation: operation["state_changed_at"],
        )
        batch = found[: body.get("limit", 100)]
        return httpx.Response(200, json={"total": len(found), "operations": batch})


def _move(operation: dict, state: str) -> None:
    """Переход, как его делает обертка: версия растет, время перехода записано, число повторов
    и время следующей попытки сброшены."""
    operation |= {
        "state": state,
        "version": operation["version"] + 1,
        "state_changed_at": datetime.now(UTC).isoformat(),
        "resends": 0,
        "next_attempt_at": None,
    }
