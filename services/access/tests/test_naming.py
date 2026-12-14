import unicodedata
import uuid

import pytest
from pydantic import ValidationError

from access import naming
from access.operations import UploadRequest

# Правила раздела «ОТПРАВКА ФАЙЛОВ» спецификации, «Проверка источника и имени файла».


@pytest.mark.parametrize(
    "name",
    [
        "",
        ".",
        "..",
        "a..b.jpg",
        "../photo.jpg",
        "dir/photo.jpg",
        "dir\\photo.jpg",
        "photo\0.jpg",
        "photo\x1f.jpg",
        "photo\x7f.jpg",
        "photo\x85.jpg",
        "photo\ud800.jpg",
        " photo.jpg",
        "photo.jpg ",
        "smile\U0001f600.jpg",
        "map\U0001f5fa.jpg",
        "rocket\U0001f680.jpg",
        "flag\U0001f1f7.jpg",
        "sun☀.jpg",
        "check✔.jpg",
        "face\U0001f92f.jpg",
        "chess\U0001fa00.jpg",
        "я" * 125 + "a",  # 251 байт
    ],
)
def test_invalid_file_name_is_rejected(name: str):
    with pytest.raises(ValueError):
        naming.file_name(name)


@pytest.mark.parametrize(
    "name",
    ["photo.jpg", "я" * 125, "my photo (1).jpg", ".bashrc", "mahjong\U0001f004.jpg", "a.b"],
)
def test_valid_file_name_is_accepted(name: str):
    assert naming.file_name(name) == name


def test_source_element_follows_the_same_rules_with_255_bytes():
    assert naming.source(["я" * 127 + "a"]) == ["я" * 127 + "a"]
    for element in ("я" * 128, "", "..", " chat", "a/b"):
        with pytest.raises(ValueError):
            naming.source([element])


def test_source_has_from_1_to_32_elements():
    assert len(naming.source(["s"] * 32)) == 32
    for elements in ([], ["s"] * 33):
        with pytest.raises(ValueError):
            naming.source(elements)


def test_source_with_name_is_at_most_2048_bytes():
    # 9 элементов по 200 байт и 9 разделителей — 1809 байт.
    source = ["s" * 200] * 9
    assert len(naming.path(source, "n" * 239).encode()) == 2048
    with pytest.raises(ValueError):
        naming.path(source, "n" * 240)


def test_names_are_normalized_to_nfc():
    nfd = unicodedata.normalize("NFD", "café")
    assert nfd != "café"
    assert naming.file_name(nfd) == "café"
    assert naming.source([nfd]) == ["café"]


@pytest.mark.parametrize(
    ("name", "extension"),
    [
        ("photo.jpg", "jpg"),
        ("archive.tar.gz", "gz"),
        ("readme", ""),
        (".bashrc", ""),
        ("file.", ""),
    ],
)
def test_extension_is_the_part_after_the_last_dot(name: str, extension: str):
    assert naming.extension(name) == extension
    file_id = uuid.uuid4()
    assert naming.uuid_name(file_id, name) == (
        f"{file_id}.{extension}" if extension else str(file_id)
    )


def test_name_from_uuid_must_fit_the_limits_too():
    request = {
        "operation_id": str(uuid.uuid4()),
        "source": ["telegram"],
        "keep_name": False,
        "size": 1,
        "sha256": "ab" * 32,
    }
    # 36 символов UUID и точка: расширение длиннее 213 байт не помещается в 250.
    assert UploadRequest.model_validate(request | {"name": "a." + "x" * 213})
    with pytest.raises(ValidationError):
        UploadRequest.model_validate(request | {"name": "a." + "x" * 214})
    # С сохранением имени то же имя допустимо.
    assert UploadRequest.model_validate(request | {"name": "a." + "x" * 214, "keep_name": True})
