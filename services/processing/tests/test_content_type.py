from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from samples import all_samples, archive, image

from processing.content_type import Verdict, check

# Формат шире: файл второго типа — правильный файл и первого.
CONTAINED = {
    ("mp4", "3gp"),
    ("mp4", "m4a"),
    ("xml", "svg"),
}


def verdict(tmp_path: Path, extension: str, content: bytes, previous: bytes = b"") -> Verdict:
    path = tmp_path / "file"
    path.write_bytes(content)
    return check(extension, path, previous)


def test_every_format_accepts_itself_and_rejects_all_others(
    tmp_path_factory: pytest.TempPathFactory,
):
    tmp_path = tmp_path_factory.mktemp("samples")
    samples = all_samples(tmp_path)
    samples["txt"] = "просто текст\n".encode()
    pairs = [
        (extension, actual) for extension in samples if extension != "txt" for actual in samples
    ]
    for actual, content in samples.items():
        (tmp_path / f"{actual}-sample").write_bytes(content)

    # В потоках, как в пуле воркеров.
    with ThreadPoolExecutor(8) as pool:
        got = pool.map(lambda pair: check(pair[0], tmp_path / f"{pair[1]}-sample", b""), pairs)
        verdicts = dict(zip(pairs, got, strict=True))

    def expected(pair: tuple[str, str]) -> Verdict:
        fits = pair[0] == pair[1] or pair in CONTAINED
        return Verdict.CONFIRMED if fits else Verdict.MISMATCH

    assert {p: v for p, v in verdicts.items() if v != expected(p)} == {}


def test_broken_file_of_the_right_type_is_rejected(tmp_path: Path):
    jpeg = image("JPEG")
    assert verdict(tmp_path, "JPG", jpeg) == Verdict.CONFIRMED
    assert verdict(tmp_path, "jpg", jpeg[: len(jpeg) // 2]) == Verdict.MISMATCH
    assert verdict(tmp_path, "jpg", b"") == Verdict.MISMATCH


@pytest.mark.parametrize("encoding", ["utf-8", "cp1251", "utf-16"])
def test_text_is_never_proved_but_binary_is_not_text(tmp_path: Path, encoding: str):
    text = "привет, мир\n".encode(encoding)
    assert verdict(tmp_path, "csv", text) == Verdict.UNPROVABLE
    assert verdict(tmp_path, "csv", image("PNG")) == Verdict.MISMATCH


def test_unlisted_format_is_compared_with_the_previous_file(tmp_path: Path):
    sqlite = b"SQLite format 3\0" + b"\x10\x00\x01\x01\x00\x40\x20\x20" + b"\0" * 76
    rar = b"Rar!\x1a\x07\x00" + b"\0" * 20
    assert verdict(tmp_path, "db", sqlite, sqlite) == Verdict.CONFIRMED
    assert verdict(tmp_path, "db", rar, sqlite) == Verdict.MISMATCH
    # Оба не распознаны или оба текст: сравнить нечего.
    assert verdict(tmp_path, "own", b"\x01\x02", b"\x03\x04") == Verdict.UNPROVABLE
    assert verdict(tmp_path, "ts", b"let a = 1\n", b"import b\n") == Verdict.UNPROVABLE
    assert verdict(tmp_path, "dat", rar, sqlite) == Verdict.UNPROVABLE


def test_document_under_a_password_is_unprovable(tmp_path: Path):
    ole = b"\xd0\xcf\x11\xe0" + b"\0" * 100
    protected = ole + "EncryptedPackage".encode("utf-16-le")
    assert verdict(tmp_path, "docx", protected) == Verdict.UNPROVABLE
    assert verdict(tmp_path, "docx", ole) == Verdict.MISMATCH
    assert verdict(tmp_path, "docx", archive(a="b")) == Verdict.MISMATCH
