"""Проверка источника и имени файла по разделу «ОТПРАВКА ФАЙЛОВ» спецификации.

Элементы источника и имя файла становятся частями пути в файловом хранилище
(`file_storage/<источник>/<имя>`, `metadata/<источник>/<имя>.json`), поэтому проверяются до
создания операции. Перед проверкой они приводятся к Unicode NFC, и дальше везде используется
приведенный вид: iOS и macOS присылают имена в NFD.
"""

import unicodedata
from uuid import UUID

MAX_ELEMENT_BYTES = 255
# Json с метаинформацией называется «<имя>.json» и тоже должен уложиться в 255 байт.
MAX_NAME_BYTES = 250
MAX_SOURCE_ELEMENTS = 32
# Предел URL у Seafile и пути у локального диска вместе с префиксами metadata/, trash/<id>/.
MAX_PATH_BYTES = 2048
# Эти диапазоны отклоняет API Seafile для создания директорий и переименования.
_EMOJI_RANGES = (
    (0x1F600, 0x1F64F),
    (0x1F300, 0x1F5FF),
    (0x1F680, 0x1F6FF),
    (0x1F1E0, 0x1F1FF),
    (0x2600, 0x26FF),
    (0x2700, 0x27BF),
    (0x1F900, 0x1F9FF),
    (0x1FA00, 0x1FAFF),
)
# Cc — управляющие символы, в том числе нулевой байт. Cs — одиночные суррогаты: json их
# пропускает, а в UTF-8 они не кодируются.
_FORBIDDEN_CATEGORIES = {"Cc", "Cs"}


def _element(value: str, max_bytes: int) -> str:
    """Элемент пути после приведения к NFC. При нарушении правила — ValueError."""
    value = unicodedata.normalize("NFC", value)
    if not value:
        raise ValueError("must not be empty")
    if any(unicodedata.category(char) in _FORBIDDEN_CATEGORIES for char in value):
        raise ValueError("must not contain control characters")
    if len(value.encode()) > max_bytes:
        raise ValueError(f"must not exceed {max_bytes} bytes in UTF-8")
    # «..» в любом месте покрывает и имя «..».
    if value == "." or ".." in value:
        raise ValueError('must not be "." and must not contain ".."')
    if "/" in value or "\\" in value:
        raise ValueError('must not contain "/" or "\\"')
    if value.startswith(" ") or value.endswith(" "):
        raise ValueError("must not start or end with a space")
    if any(low <= ord(char) <= high for char in value for low, high in _EMOJI_RANGES):
        raise ValueError("must not contain emoji")
    return value


def source(elements: list[str]) -> list[str]:
    if not 1 <= len(elements) <= MAX_SOURCE_ELEMENTS:
        raise ValueError(f"source must have from 1 to {MAX_SOURCE_ELEMENTS} elements")
    return [_element(element, MAX_ELEMENT_BYTES) for element in elements]


def file_name(name: str) -> str:
    return _element(name, MAX_NAME_BYTES)


def path(elements: list[str], name: str) -> str:
    """Источник и имя, записанные через «/»: так они хранятся в резервировании и индексе."""
    joined = "/".join([*elements, name])
    if len(joined.encode()) > MAX_PATH_BYTES:
        raise ValueError(f"source with file name must not exceed {MAX_PATH_BYTES} bytes in UTF-8")
    return joined


def extension(name: str) -> str:
    """Расширение — часть после последней точки. У «readme», «.bashrc» и «file.» его нет."""
    stem, _, suffix = name.rpartition(".")
    return suffix if stem else ""


def uuid_name(file_id: UUID, name: str) -> str:
    """Имя файла, загруженного без сохранения имени: UUID файла и расширение присланного."""
    suffix = extension(name)
    return f"{file_id}.{suffix}" if suffix else str(file_id)
