"""Настоящие файлы разных форматов: их создают Pillow, ffmpeg и стандартная библиотека."""

import gzip
import io
import subprocess
import tarfile
import zipfile
from pathlib import Path

from PIL import Image
from pypdf import PdfWriter

_ODT = "application/vnd.oasis.opendocument.text"


def image(format: str) -> bytes:
    buffer = io.BytesIO()
    Image.effect_noise((64, 64), 50).convert("RGB").save(buffer, format)
    return buffer.getvalue()


def media(tmp_path: Path, name: str, *options: str, video: bool = True) -> bytes:
    path = tmp_path / name
    source = ["-f", "lavfi", "-i", "testsrc2=s=64x64:r=10:d=1"] if video else []
    sound = ["-f", "lavfi", "-i", "sine=d=1"]
    subprocess.run(["ffmpeg", "-v", "error", "-y", *source, *sound, *options, path], check=True)
    return path.read_bytes()


def archive(**members: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as file:
        for name, content in members.items():
            file.writestr(name, content)
    return buffer.getvalue()


def tar(mode: str) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode=mode) as file:
        file.addfile(tarfile.TarInfo("a.txt"))
    return buffer.getvalue()


def pdf() -> bytes:
    buffer, writer = io.BytesIO(), PdfWriter()
    writer.add_blank_page(100, 100)
    writer.write(buffer)
    return buffer.getvalue()


def all_samples(tmp_path: Path) -> dict[str, bytes]:
    """По настоящему файлу на расширение."""

    def office(part: str) -> bytes:
        return archive(**{"[Content_Types].xml": "<Types/>", part: "<x/>"})

    x264 = ("-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac")
    return {
        "jpg": image("JPEG"),
        "png": image("PNG"),
        "gif": image("GIF"),
        "webp": image("WEBP"),
        "bmp": image("BMP"),
        "tiff": image("TIFF"),
        "heic": image("HEIF"),
        "avif": image("AVIF"),
        "mp4": media(tmp_path, "a.mp4", *x264),
        "mov": media(tmp_path, "a.mov", *x264),
        "3gp": media(tmp_path, "a.3gp", *x264),
        "m4a": media(tmp_path, "a.m4a", video=False),
        "mkv": media(tmp_path, "a.mkv", *x264),
        "webm": media(tmp_path, "a.webm", "-c:v", "libvpx", "-c:a", "libopus"),
        "avi": media(tmp_path, "a.avi"),
        "opus": media(tmp_path, "a.opus", video=False),
        "mp3": media(tmp_path, "a.mp3", video=False),
        "wav": media(tmp_path, "a.wav", video=False),
        "flac": media(tmp_path, "a.flac", video=False),
        "pdf": pdf(),
        "docx": office("word/document.xml"),
        "xlsx": office("xl/workbook.xml"),
        "odt": archive(mimetype=_ODT),
        "epub": archive(mimetype="application/epub+zip"),
        "tar": tar("w"),
        "tgz": tar("w:gz"),
        "tgs": gzip.compress(b'{"v": "5.5", "layers": []}'),
        "json": '{"a": "б"}'.encode(),
        "xml": b'<?xml version="1.0"?><a><b/></a>',
        "svg": b'<svg xmlns="http://www.w3.org/2000/svg"/>',
    }
