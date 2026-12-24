"""Соответствие содержимого файла его расширению.

Где тип можно доказать, файл разбирает парсер формата. Остальные форматы libmagic сравнивает с
прежним файлом. Тип текста и нераспознанных данных из содержимого не следует: для них остается
сверка расширения, которое назвал сервис-пользователь.
"""

import codecs
import gzip
import json
import logging
import mmap
import re
import shutil
import subprocess
import tarfile
import zipfile
from collections.abc import Callable
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import Any
from xml.parsers import expat

import magic
import pillow_heif
from PIL import Image
from pypdf import PdfReader

logger = logging.getLogger(__name__)

# Сколько первых байт прежнего и нового файла сравнивает libmagic.
HEAD_SIZE = 64 * 1024
# Больше этого json и tgs в памяти не разбираются.
_MAX_PARSED = 64 * 1024**2
_FFPROBE_TIMEOUT = 120

pillow_heif.register_heif_opener()
# Pillow отказывает при удвоенном пределе: снимки на 200 мегапикселей проходят.
Image.MAX_IMAGE_PIXELS = 110_000_000
_magic = magic.Magic(mime=True, mime_encoding=True)


class Verdict(StrEnum):
    CONFIRMED = "confirmed"
    MISMATCH = "mismatch"
    # Содержимое расширению не противоречит, но и не доказывает его.
    UNPROVABLE = "unprovable"


class _UnprovableError(Exception):
    """Парсер не может ни подтвердить, ни опровергнуть тип."""


def require_tools() -> None:
    """Без ffprobe каждая подмена медиафайла выглядела бы отказом: сервис с ним не запускается."""
    if shutil.which("ffprobe") is None:
        raise RuntimeError("ffprobe is not installed")


def check(extension: str, path: Path, previous_head: bytes) -> Verdict:
    """Соответствует ли файл `path` расширению. `previous_head` — начало прежнего файла с этим
    расширением, `HEAD_SIZE` байт."""
    extension = extension.lower()
    try:
        if extension in _TEXT:
            return Verdict.UNPROVABLE if _is_text(path) else Verdict.MISMATCH
        if extension in _PARSERS:
            return Verdict.CONFIRMED if _PARSERS[extension](path) else Verdict.MISMATCH
    except _UnprovableError:
        return Verdict.UNPROVABLE
    except MemoryError:
        raise
    except Exception as error:
        # На чужих данных парсеры бросают что угодно: файл этого типа они бы разобрали.
        logger.info("file is not parsed", extra={"extension": extension, "error": repr(error)})
        return Verdict.MISMATCH
    if extension in _MEANINGLESS:
        return Verdict.UNPROVABLE
    return _compare(previous_head, _head(path, HEAD_SIZE))


def _head(path: Path, size: int) -> bytes:
    with path.open("rb") as file:
        return file.read(size)


def _compare(previous: bytes, new: bytes) -> Verdict:
    def kind(head: bytes) -> str:
        mime, _, charset = _magic.from_buffer(head).partition("; charset=")
        # Вид текста libmagic угадывает, у двух файлов одного формата он бывает разным.
        return mime if charset == "binary" else "text"

    kinds = kind(previous), kind(new)
    if kinds[0] != kinds[1]:
        return Verdict.MISMATCH
    if kinds[0] in ("text", "application/octet-stream", "inode/x-empty"):
        return Verdict.UNPROVABLE
    return Verdict.CONFIRMED


# Управляющие байты, которых в тексте не бывает, в любой однобайтовой кодировке и в UTF-8.
_CONTROL = bytes(set(range(32)) - set(b"\t\n\r\f\x1b"))
_CONTROL_TEXT = re.compile(f"[{re.escape(_CONTROL.decode())}]")


def _is_text(path: Path) -> bool:
    utf16 = _head(path, 2) in (codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)
    decoder = codecs.getincrementaldecoder("utf-16")()
    with path.open("rb") as file:
        while chunk := file.read(1024**2):
            if utf16:
                if _CONTROL_TEXT.search(decoder.decode(chunk)):
                    return False
            elif len(chunk.translate(None, _CONTROL)) != len(chunk):
                return False
    if utf16:
        decoder.decode(b"", final=True)
    return True


def _image(format: str, path: Path) -> bool:
    try:
        with Image.open(path, formats=[format]) as image:
            image.load()
    except Image.DecompressionBombError:
        raise _UnprovableError from None
    return True


def _media(
    demuxer: str,
    path: Path,
    *,
    audio: bool = False,
    fits: Callable[[dict[str, Any]], bool] = lambda info: True,
) -> bool:
    """Открывает ли файл именно этот демультиплексор и есть ли в нем дорожки. `audio` — видео
    быть не должно, обложка не в счет. Белые списки не дают файлу сослаться на другие."""
    command = ["ffprobe", "-v", "error", "-of", "json", "-show_format", "-show_streams"]
    limits = ["-protocol_whitelist", "file", "-format_whitelist", demuxer]
    done = subprocess.run(
        [*command, *limits, f"file:{path}"],
        capture_output=True,
        timeout=_FFPROBE_TIMEOUT,
        check=True,
    )
    info = json.loads(done.stdout)
    kinds = {
        stream.get("codec_type")
        for stream in info["streams"]
        if not stream["disposition"]["attached_pic"]
    }
    if audio:
        return "audio" in kinds and "video" not in kinds and fits(info)
    return bool(kinds & {"audio", "video"}) and fits(info)


def _brand(info: dict[str, Any]) -> str:
    """Разновидность контейнера ISO. У старых mov ее нет."""
    return info["format"].get("tags", {}).get("major_brand", "qt  ")


_ISO = "mov,mp4,m4a,3gp,3g2,mj2"
# Mov и картинки heif и avif: тот же контейнер, но не mp4.
_NOT_MP4 = ("qt  ", "mif", "msf", "hei", "hev", "avif", "avis")
_mp4 = partial(_media, _ISO, fits=lambda info: not _brand(info).startswith(_NOT_MP4))
_mov = partial(_media, _ISO, fits=lambda info: _brand(info) == "qt  ")
_3gp = partial(_media, _ISO, fits=lambda info: _brand(info).startswith("3g"))
_m4a = partial(_media, _ISO, audio=True)
_opus = partial(
    _media, "ogg", audio=True, fits=lambda i: any(s["codec_name"] == "opus" for s in i["streams"])
)


def _matroska(doctype: bytes, path: Path) -> bool:
    # ffprobe mkv и webm не различает, а в заголовке EBML (элемент 0x4282) назван один из них.
    named = re.search(rb"\x42\x82[\x80-\xff]([a-z]+)", _head(path, 128))
    return named is not None and named[1] == doctype and _media("matroska,webm", path)


def _pdf(path: Path) -> bool:
    if b"%PDF-" not in _head(path, 1024):
        return False
    return "/Root" in PdfReader(path).trailer


def _zip(path: Path, *members: str) -> bool:
    # Конец архива ищется с хвоста файла, поэтому начало проверяется отдельно.
    if not _head(path, 2) == b"PK":
        return False
    with zipfile.ZipFile(path) as archive:
        return set(members) <= set(archive.namelist())


def _office(main_part: str, path: Path) -> bool:
    if _head(path, 4) == b"\xd0\xcf\x11\xe0":
        # Документ под паролем: что внутри, без пароля не узнать.
        with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
            if data.find("EncryptedPackage".encode("utf-16-le")) >= 0:
                raise _UnprovableError
        return False
    return _zip(path, "[Content_Types].xml", main_part)


def _zip_with_mimetype(mimetype: str, path: Path) -> bool:
    """Книги и документы, которые называют свой тип первым файлом архива."""
    if not _zip(path, "mimetype"):
        return False
    with zipfile.ZipFile(path) as archive, archive.open("mimetype") as file:
        return file.read(256).strip() == mimetype.encode()


def _gzip(path: Path) -> bool:
    with gzip.open(path) as file:
        file.read(HEAD_SIZE)
    return True


def _tar(mode: str, path: Path) -> bool:
    with tarfile.open(path, mode) as archive:
        archive.next()
    return True


def _tgs(path: Path) -> bool:
    """Стикер Telegram — анимация Lottie, json в gzip."""
    with gzip.open(path) as file:
        content = json.loads(file.read(_MAX_PARSED))
    return {"v", "layers"} <= content.keys()


def _json(path: Path) -> bool:
    if path.stat().st_size > _MAX_PARSED:
        if _is_text(path):
            raise _UnprovableError
        return False
    json.loads(path.read_bytes())
    return True


def _xml(root: str | None, path: Path) -> bool:
    names: list[str] = []
    parser = expat.ParserCreate()

    def start(name: str, _: dict[str, str]) -> None:
        names.append(name.rpartition(":")[2])
        parser.StartElementHandler = None

    parser.StartElementHandler = start
    with path.open("rb") as file:
        parser.ParseFile(file)
    return root is None or names == [root]


_ODF = "application/vnd.oasis.opendocument."
_PARSERS: dict[str, Callable[[Path], bool]] = {
    **dict.fromkeys(("jpg", "jpeg", "jpe"), partial(_image, "JPEG")),
    "png": partial(_image, "PNG"),
    "gif": partial(_image, "GIF"),
    "webp": partial(_image, "WEBP"),
    "bmp": partial(_image, "BMP"),
    "ico": partial(_image, "ICO"),
    **dict.fromkeys(("tif", "tiff"), partial(_image, "TIFF")),
    **dict.fromkeys(("heic", "heif"), partial(_image, "HEIF")),
    "avif": partial(_image, "AVIF"),
    **dict.fromkeys(("mp4", "m4v"), _mp4),
    "mov": _mov,
    **dict.fromkeys(("3gp", "3g2"), _3gp),
    "m4a": _m4a,
    "mkv": partial(_matroska, b"matroska"),
    "webm": partial(_matroska, b"webm"),
    "avi": partial(_media, "avi"),
    "flv": partial(_media, "flv"),
    "wmv": partial(_media, "asf"),
    **dict.fromkeys(("ogg", "ogv"), partial(_media, "ogg")),
    "oga": partial(_media, "ogg", audio=True),
    "opus": _opus,
    "wma": partial(_media, "asf", audio=True),
    "mp3": partial(_media, "mp3", audio=True),
    "wav": partial(_media, "wav", audio=True),
    "flac": partial(_media, "flac", audio=True),
    "aac": partial(_media, "aac", audio=True),
    "pdf": _pdf,
    "zip": _zip,
    "docx": partial(_office, "word/document.xml"),
    "xlsx": partial(_office, "xl/workbook.xml"),
    "pptx": partial(_office, "ppt/presentation.xml"),
    "odt": partial(_zip_with_mimetype, _ODF + "text"),
    "ods": partial(_zip_with_mimetype, _ODF + "spreadsheet"),
    "odp": partial(_zip_with_mimetype, _ODF + "presentation"),
    "epub": partial(_zip_with_mimetype, "application/epub+zip"),
    "gz": _gzip,
    "tar": partial(_tar, "r:"),
    "tgz": partial(_tar, "r:gz"),
    "tgs": _tgs,
    "json": _json,
    "xml": partial(_xml, None),
    "svg": partial(_xml, "svg"),
    "fb2": partial(_xml, "FictionBook"),
}
# Любой текст — правильный файл каждого из этих форматов.
_TEXT = frozenset(
    "txt md csv tsv log srt vtt ass ini cfg conf yaml yml toml html htm css js py sh sql".split()
)
# Расширения, которые о содержимом ничего не говорят: два таких файла и не обязаны быть похожи.
_MEANINGLESS = frozenset(["", "bin", "dat", "data", "tmp", "bak"])
