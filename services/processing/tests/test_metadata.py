"""Json после изменения метаинформации и подмены: только пространство создавшего операцию,
авторство его ключей и новая запись истории, у подмены еще размер и хеш."""

import copy
import json
import uuid
from datetime import UTC, datetime

from processing.metadata import changed_json, replaced_json
from processing.wrapper_client import Operation

ME, OTHER = str(uuid.uuid4()), str(uuid.uuid4())
ADDED = "2026-12-14T10:00:05+00:00"
NOW = datetime(2026, 12, 15, 9, 30, tzinfo=UTC)
AT = NOW.isoformat()


def previous(mine: dict | None = None) -> dict:
    """Json файла с чужим пространством и, если задано, своим."""
    custom = {OTHER: {"caption": "чужое"}}
    authorship = {
        OTHER: {
            "client_name": "Другой",
            "keys": {"caption": {"added_at": ADDED, "modified_at": ADDED}},
        }
    }
    if mine is not None:
        custom[ME] = mine
        authorship[ME] = {
            "client_name": "Старое название",
            "keys": {key: {"added_at": ADDED, "modified_at": ADDED} for key in mine},
        }
    history = [{"operation_id": str(uuid.uuid4()), "change_type": "added", "changed_at": ADDED}]
    return {
        "system": {
            "file_id": str(uuid.uuid4()),
            "history": history,
            "custom_authorship": authorship,
        },
        "custom": custom,
    }


def change(update: dict | None = None, delete: list[str] | None = None) -> Operation:
    return Operation(
        id=uuid.uuid4(),
        type="metadata_change",
        state="processing",
        version=2,
        params={"file_id": str(uuid.uuid4()), "update": update or {}, "delete": delete or []},
        client_id=uuid.UUID(ME),
        client_name="Новое название",
        state_changed_at=NOW,
    )


def test_only_the_own_namespace_and_the_sent_keys_change():
    before = previous({"a": 1, "b": {"x": 1}, "c": 3})
    operation = change(update={"b": {"y": 2}, "d": 4}, delete=["c"])

    after = changed_json(before, operation)

    assert after["custom"] == {OTHER: {"caption": "чужое"}, ME: {"a": 1, "b": {"y": 2}, "d": 4}}
    authorship = after["system"]["custom_authorship"]
    assert authorship[OTHER] == before["system"]["custom_authorship"][OTHER]
    assert authorship[ME] == {
        "client_name": "Новое название",
        "keys": {
            "a": {"added_at": ADDED, "modified_at": ADDED},
            "b": {"added_at": ADDED, "modified_at": AT},
            "d": {"added_at": AT, "modified_at": AT},
        },
    }
    assert after["system"]["history"][-1] == {
        "operation_id": str(operation.id),
        "change_type": "metadata_changed",
        "client_id": ME,
        "client_name": "Новое название",
        "changed_at": AT,
    }
    assert after["system"]["history"][:-1] == before["system"]["history"]


def test_namespace_appears_with_the_first_key_and_disappears_with_the_last():
    created = changed_json(previous(), change(update={"a": 1}))

    assert created["custom"][ME] == {"a": 1}
    assert created["system"]["custom_authorship"][ME]["keys"] == {
        "a": {"added_at": AT, "modified_at": AT}
    }

    deleted = changed_json(previous({"a": 1}), change(delete=["a", "absent"]))

    assert ME not in deleted["custom"]
    assert ME not in deleted["system"]["custom_authorship"]
    assert deleted["custom"] == {OTHER: {"caption": "чужое"}}


def test_key_sent_with_its_old_value_gets_a_new_modification_time():
    after = changed_json(previous({"a": 1}), change(update={"a": 1}))

    assert after["system"]["custom_authorship"][ME]["keys"]["a"] == {
        "added_at": ADDED,
        "modified_at": AT,
    }


def test_same_previous_json_and_operation_give_the_same_bytes_and_the_input_is_untouched():
    before = previous({"a": 1})
    kept = copy.deepcopy(before)
    operation = change(update={"b": 2}, delete=["a"])

    first, second = changed_json(before, operation), changed_json(before, operation)

    assert json.dumps(first, ensure_ascii=False) == json.dumps(second, ensure_ascii=False)
    assert before == kept


def replacement(metadata: dict | None = None) -> Operation:
    params = {"file_id": str(uuid.uuid4()), "extension": "jpg", "size": 7, "sha256": "cd" * 32}
    operation = change()
    operation.type, operation.params = "replace", params | {"metadata": metadata or {}}
    return operation


def test_replacement_changes_only_size_hash_and_history():
    before = previous({"a": 1})
    before["system"] |= {
        "name": "фото.jpg",
        "extension": "jpg",
        "size": 3,
        "sha256": "ab" * 32,
        "source": ["telegram"],
        "added_at": ADDED,
        "added_by": {"client_id": OTHER, "client_name": "Другой"},
    }
    kept = copy.deepcopy(before)
    operation = replacement()

    after = replaced_json(before, operation)

    record = {
        "operation_id": str(operation.id),
        "change_type": "replaced",
        "client_id": ME,
        "client_name": "Новое название",
        "changed_at": AT,
    }
    # Без новой метаинформации пространства и авторство, в том числе название, не тронуты.
    expected = copy.deepcopy(kept)
    expected["system"] |= {"size": 7, "sha256": "cd" * 32}
    expected["system"]["history"].append(record)
    assert after == expected
    assert before == kept


def test_replacement_metadata_is_applied_to_the_own_namespace_like_a_metadata_change():
    before = previous({"a": 1, "b": 2})

    after = replaced_json(before, replacement({"b": 3, "c": 4}))

    changed = changed_json(before, change(update={"b": 3, "c": 4}))
    assert after["custom"] == {OTHER: {"caption": "чужое"}, ME: {"a": 1, "b": 3, "c": 4}}
    assert after["custom"] == changed["custom"]
    assert after["system"]["custom_authorship"] == changed["system"]["custom_authorship"]
