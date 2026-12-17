import uuid

import pytest
from conftest import issue, new_operation
from fastapi.testclient import TestClient

ADDED_AT = "2026-12-12T10:00:00Z"


@pytest.fixture
def root() -> str:
    """Свой корень источников у каждого теста: база общая на все тесты сессии."""
    return f"search-{uuid.uuid4()}"


@pytest.fixture
def put(client: TestClient, operation: dict):
    """Записать файлы в индекс примитивом 7, по шагу операции на файл. Возвращает id файла."""
    numbers = iter(range(1, 1000))

    def put(
        source: str,
        name: str = "photo.jpg",
        *,
        added_by: str | None = None,
        modified_by: str | None = None,
        added_at: str = ADDED_AT,
        file_id: str | None = None,
    ) -> str:
        added_by = added_by or str(uuid.uuid4())
        modified_by = modified_by or added_by
        file_id = file_id or str(uuid.uuid4())
        stem, _, suffix = name.rpartition(".")
        history = [
            {
                "operation_id": str(uuid.uuid4()),
                "change_type": change_type,
                "client_id": client_id,
                "changed_at": added_at,
            }
            for change_type, client_id in [("added", added_by), ("metadata_changed", modified_by)]
        ]
        body = {
            "step": {"id": str(uuid.uuid4()), "number": next(numbers), "expected_state": "created"},
            "entry": {
                "file_id": file_id,
                "source": source,
                "name": name,
                "extension": suffix if stem else "",
                "file_path": f"file_storage/{source}/{name}",
                "metadata_path": f"metadata/{source}/{name}.json",
                "size": 5,
                "sha256": "ab" * 32,
                "added_by": added_by,
                "modified_by": modified_by,
                "added_at": added_at,
                "modified_at": added_at,
            },
            "history": history if modified_by != added_by else history[:1],
        }
        response = client.post(f"/operations/{operation['id']}/index-entries", json=body)
        assert response.status_code == 201, response.json()
        return file_id

    return put


def search(client: TestClient, **conditions) -> dict:
    response = client.post("/index/search", json=conditions)
    assert response.status_code == 200, response.json()
    return response.json()


def found(client: TestClient, **conditions) -> set[str]:
    return {entry["file_id"] for entry in search(client, **conditions)["entries"]}


def test_source_finds_its_files_and_subsources_but_not_a_longer_name(
    client: TestClient, put, root: str
):
    own = put(f"{root}/a/b")
    nested = put(f"{root}/a/b/c")
    put(f"{root}/a/bc")
    put(f"{root}/a")

    assert found(client, source=f"{root}/a/b") == {own, nested}


def test_source_with_like_wildcards_matches_only_literally(client: TestClient, put, root: str):
    literal = put(f"{root}/x_y%/z")
    put(f"{root}/xay1/z")

    assert found(client, source=f"{root}/x_y%") == {literal}


def test_client_filter_tells_apart_in_history_added_and_last_modified(
    client: TestClient, put, root: str
):
    me, other = str(uuid.uuid4()), str(uuid.uuid4())
    only_mine = put(root, "1.jpg", added_by=me)
    changed_by_me = put(root, "2.jpg", added_by=other, modified_by=me)
    changed_by_other = put(root, "3.jpg", added_by=me, modified_by=other)
    put(root, "4.jpg", added_by=other)

    assert found(client, client_id=me) == {only_mine, changed_by_me, changed_by_other}
    assert found(client, client_id=me, client_role="any") == found(client, client_id=me)
    assert found(client, client_id=me, client_role="added") == {only_mine, changed_by_other}
    assert found(client, client_id=me, client_role="last_modified") == {only_mine, changed_by_me}


def test_extension_ignores_case_and_empty_means_without_extension(
    client: TestClient, put, root: str
):
    lower, upper = put(root, "a.jpg"), put(root, "b.JPG")
    put(root, "c.png")
    bare = put(root, "readme")

    assert found(client, source=root, extension="Jpg") == {lower, upper}
    assert found(client, source=root, extension="") == {bare}


def test_conditions_combine(client: TestClient, put, root: str):
    me = str(uuid.uuid4())
    wanted = put(f"{root}/a", "1.jpg", added_by=me)
    put(f"{root}/a", "2.png", added_by=me)
    put(f"{root}/b", "3.jpg", added_by=me)
    put(f"{root}/a", "4.jpg")

    assert found(client, source=f"{root}/a", extension="jpg", client_id=me) == {wanted}


def test_ids_find_existing_entries_and_skip_missing(client: TestClient, put, root: str):
    first, second = put(root, "1.jpg"), put(root, "2.jpg")
    put(root, "3.jpg")

    answer = search(client, file_ids=[first, second, str(uuid.uuid4())])

    assert {entry["file_id"] for entry in answer["entries"]} == {first, second}
    assert answer["more"] is False
    entry = next(entry for entry in answer["entries"] if entry["file_id"] == first)
    assert entry["file_path"] == f"file_storage/{root}/1.jpg"
    assert entry["metadata_path"] == f"metadata/{root}/1.jpg.json"


def test_pages_follow_added_at_then_file_id_without_gaps_or_repeats(
    client: TestClient, put, root: str
):
    # Две записи с одной датой: их порядок решает id файла.
    same_time = sorted(str(uuid.uuid4()) for _ in range(2))
    order = [
        put(root, "1.jpg", added_at="2026-12-12T09:00:00Z"),
        put(root, "2.jpg", added_at="2026-12-12T10:00:00.000001Z", file_id=same_time[1]),
        put(root, "3.jpg", added_at="2026-12-12T10:00:00.000001Z", file_id=same_time[0]),
        put(root, "4.jpg", added_at="2026-12-12T11:00:00Z"),
        put(root, "5.jpg", added_at="2026-12-12T12:00:00Z"),
    ]
    expected = [order[0], same_time[0], same_time[1], order[3], order[4]]

    pages, after = [], None
    while True:
        page = search(client, source=root, limit=2, **({"after": after} if after else {}))
        pages.append([entry["file_id"] for entry in page["entries"]])
        if not page["more"]:
            break
        last = page["entries"][-1]
        after = {"added_at": last["added_at"], "file_id": last["file_id"]}

    assert pages == [expected[:2], expected[2:4], expected[4:]]


def test_all_files_fit_one_page_without_more(client: TestClient, put, root: str):
    put(root, "1.jpg")
    put(root, "2.jpg")

    page = search(client, source=root, limit=2)

    assert len(page["entries"]) == 2
    assert page["more"] is False


@pytest.mark.parametrize(
    "conditions",
    [
        {"limit": 0},
        {"limit": 1001},
        {"source": ""},
        {"client_role": "owner"},
        {"after": {"added_at": "2026-12-12T10:00:00", "file_id": str(uuid.uuid4())}},
        {"file_ids": [str(uuid.uuid4()) for _ in range(1001)]},
    ],
)
def test_invalid_conditions_are_rejected(client: TestClient, conditions: dict):
    assert client.post("/index/search", json=conditions).status_code == 422


def sources(client: TestClient, source: str | None = None) -> dict:
    response = client.post("/index/sources", json={"source": source} if source else {})
    assert response.status_code == 200, response.json()
    return response.json()


def test_sources_list_only_the_next_level_with_direct_file_counts(
    client: TestClient, put, root: str
):
    put(f"{root}/a/b", "1.jpg")
    put(f"{root}/a/b", "2.jpg")
    put(f"{root}/a/b/c", "3.jpg")
    put(f"{root}/a/b/c/d", "4.jpg")
    put(f"{root}/a/bc", "5.jpg")
    put(f"{root}/a/e/f", "6.jpg")

    listing = sources(client, f"{root}/a")

    assert listing == {
        "exists": True,
        "sources": [
            {"name": "b", "has_subsources": True, "files": 2},
            {"name": "bc", "has_subsources": False, "files": 1},
            {"name": "e", "has_subsources": True, "files": 0},
        ],
    }
    assert sources(client, f"{root}/a/b")["sources"] == [
        {"name": "c", "has_subsources": True, "files": 1}
    ]


def test_top_level_lists_first_elements_of_sources(client: TestClient, put, root: str):
    put(root, "1.jpg")
    put(f"{root}/a", "2.jpg")

    listing = sources(client)

    assert listing["exists"] is True
    assert {"name": root, "has_subsources": True, "files": 1} in listing["sources"]


def test_missing_source_differs_from_a_source_without_subsources(
    client: TestClient, put, root: str
):
    put(f"{root}/a", "1.jpg")
    put(f"{root}/a_", "2.jpg")

    assert sources(client, f"{root}/a") == {"exists": True, "sources": []}
    assert sources(client, f"{root}/b") == {"exists": False, "sources": []}
    # «%» и «_» сравниваются буквально, а «a/» не префикс «a_/».
    assert sources(client, f"{root}/%")["exists"] is False


def test_lock_check_returns_only_locked_files(client: TestClient):
    locked, free = str(uuid.uuid4()), str(uuid.uuid4())
    body = new_operation(type="upload", lock_new_files=[locked])
    assert issue(client, body).status_code == 201
    assert client.post("/operations", json=body).status_code == 201

    response = client.post("/file-locks/check", json={"file_ids": [locked, free]})

    assert response.status_code == 200
    assert response.json() == {"locked": [locked]}
    assert client.post("/file-locks/check", json={"file_ids": []}).json() == {"locked": []}


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/index/sources", {"source": ""}),
        ("/file-locks/check", {"file_ids": [str(uuid.uuid4()) for _ in range(1001)]}),
        ("/file-locks/check", {}),
    ],
)
def test_invalid_read_requests_are_rejected(client: TestClient, path: str, body: dict):
    assert client.post(path, json=body).status_code == 422
