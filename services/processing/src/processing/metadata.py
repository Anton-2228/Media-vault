"""Json файл с метаинформацией и индексная запись, выведенная из него.

Формат json задает этот сервис, он описан в `README.md`, раздел «Json с метаинформацией».
Индексная запись выводится только из json: тем же способом индекс строится сканированием
хранилища (шаг 4.4 дорожной карты).
"""

import copy
from enum import StrEnum
from typing import Any

from processing.wrapper_client import Operation


class ChangeType(StrEnum):
    """Значение `change_type` в записи истории файла: по одному на изменяющую операцию, кроме
    удаления — у удаленного файла нет json, в который можно дописать историю."""

    ADDED = "added"
    REPLACED = "replaced"
    METADATA_CHANGED = "metadata_changed"


def file_path(source: list[str], name: str) -> str:
    return "/".join(["file_storage", *source, name])


def metadata_path(source: list[str], name: str) -> str:
    return "/".join(["metadata", *source, f"{name}.json"])


def upload_json(operation: Operation) -> dict[str, Any]:
    """Json нового файла. Содержимое зависит только от операции, поэтому повтор шага пишет те
    же байты: время добавления — момент перехода операции в «в обработке»."""
    params = operation.params
    at = operation.state_changed_at.isoformat()
    client_id = str(operation.client_id)
    client = {"client_id": client_id, "client_name": operation.client_name}
    custom = params["metadata"]
    # Пространство появляется, только если сервис-пользователь прислал хотя бы одно поле.
    authorship = {
        client_id: {
            "client_name": operation.client_name,
            "keys": {key: {"added_at": at, "modified_at": at} for key in custom},
        }
    }
    return {
        "system": {
            "file_id": params["file_id"],
            "name": params["stored_name"],
            "extension": params["extension"],
            "size": params["size"],
            "sha256": params["sha256"],
            "source": params["source"],
            "added_at": at,
            "added_by": client,
            "history": [
                {
                    "operation_id": str(operation.id),
                    "change_type": ChangeType.ADDED,
                    **client,
                    "changed_at": at,
                }
            ],
            "custom_authorship": authorship if custom else {},
        },
        "custom": {client_id: custom} if custom else {},
    }


def changed_json(previous: dict[str, Any], operation: Operation) -> dict[str, Any]:
    """Json после изменения метаинформации. Выводится только из прежнего json и операции,
    поэтому повтор шага пишет те же байты: время изменения — момент перехода в «в обработке».

    Меняется только пространство создавшего операцию и авторство его ключей. Пространство
    появляется с первым ключом и исчезает с последним; ключ, присланный с прежним значением,
    считается измененным. Порядок ключей сохраняется, новые идут в конец."""
    content = copy.deepcopy(previous)
    params = operation.params
    _change_namespace(content, operation, params["update"], params["delete"])
    _add_history(content, operation, ChangeType.METADATA_CHANGED)
    return content


def replaced_json(previous: dict[str, Any], operation: Operation) -> dict[str, Any]:
    """Json после подмены файла: новые размер, хеш и запись истории. Новая пользовательская
    метаинформация, если она прислана, применяется к пространству выполнившего подмену, как при
    изменении метаинформации. Выводится только из прежнего json и операции, как `changed_json`."""
    content = copy.deepcopy(previous)
    params = operation.params
    content["system"] |= {"size": params["size"], "sha256": params["sha256"]}
    if params["metadata"]:
        _change_namespace(content, operation, params["metadata"], [])
    _add_history(content, operation, ChangeType.REPLACED)
    return content


def _change_namespace(
    content: dict[str, Any], operation: Operation, update: dict[str, Any], delete: list[str]
) -> None:
    at = operation.state_changed_at.isoformat()
    client_id = str(operation.client_id)
    custom, authorship = content["custom"], content["system"]["custom_authorship"]
    namespace = custom.get(client_id, {})
    keys = authorship.get(client_id, {}).get("keys", {})
    for key in delete:
        namespace.pop(key, None)
        keys.pop(key, None)
    for key, value in update.items():
        namespace[key] = value
        keys[key] = {"added_at": keys.get(key, {}).get("added_at", at), "modified_at": at}
    if namespace:
        custom[client_id] = namespace
        authorship[client_id] = {"client_name": operation.client_name, "keys": keys}
    else:
        custom.pop(client_id, None)
        authorship.pop(client_id, None)


def _add_history(content: dict[str, Any], operation: Operation, change_type: ChangeType) -> None:
    content["system"]["history"].append(
        {
            "operation_id": str(operation.id),
            "change_type": change_type,
            "client_id": str(operation.client_id),
            "client_name": operation.client_name,
            "changed_at": operation.state_changed_at.isoformat(),
        }
    )


def index_entry(content: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Индексная запись и строки истории в теле примитива 7 обертки."""
    system = content["system"]
    source, name = system["source"], system["name"]
    history = [
        {key: row[key] for key in ("operation_id", "change_type", "client_id", "changed_at")}
        for row in system["history"]
    ]
    first, last = history[0], history[-1]
    entry = {
        "file_id": system["file_id"],
        "source": "/".join(source),
        "name": name,
        "extension": system["extension"],
        "file_path": file_path(source, name),
        "metadata_path": metadata_path(source, name),
        "size": system["size"],
        "sha256": system["sha256"],
        "added_by": first["client_id"],
        "modified_by": last["client_id"],
        "added_at": first["changed_at"],
        "modified_at": last["changed_at"],
    }
    return entry, history
