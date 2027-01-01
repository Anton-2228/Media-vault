"""Проверка и нормализация фильтров подписки (источник, расширение, название клиента)."""

import unicodedata

MAX_ELEMENT_BYTES = 255
MAX_SOURCE_ELEMENTS = 32
MAX_PATH_BYTES = 2048
MAX_CLIENT_NAME_LENGTH = 128

# Диапазоны эмодзи, которые отклоняет API Seafile для директорий и переименования.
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
_FORBIDDEN_CATEGORIES = {"Cc", "Cs"}


def _source_element(value: str) -> str:
    normalized = unicodedata.normalize("NFC", value)
    if not normalized:
        raise ValueError("must not be empty")
    if any(unicodedata.category(ch) in _FORBIDDEN_CATEGORIES for ch in normalized):
        raise ValueError("must not contain control characters")
    if len(normalized.encode()) > MAX_ELEMENT_BYTES:
        raise ValueError(f"must not exceed {MAX_ELEMENT_BYTES} bytes in UTF-8")
    if normalized == "." or ".." in normalized or "/" in normalized or "\\" in normalized:
        raise ValueError('must not be ".", contain "..", "/" or "\\"')
    if normalized.startswith(" ") or normalized.endswith(" "):
        raise ValueError("must not start or end with a space")
    if any(low <= ord(ch) <= high for ch in normalized for low, high in _EMOJI_RANGES):
        raise ValueError("must not contain emoji")
    return normalized


def source(elements: list[str]) -> list[str]:
    """Проверяет источник по правилам загрузки и приводит элементы к Unicode NFC."""
    if not 1 <= len(elements) <= MAX_SOURCE_ELEMENTS:
        raise ValueError(f"source must have from 1 to {MAX_SOURCE_ELEMENTS} elements")
    normalized = [_source_element(element) for element in elements]
    if len("/".join(normalized).encode()) > MAX_PATH_BYTES:
        raise ValueError(f"source must not exceed {MAX_PATH_BYTES} bytes in UTF-8")
    return normalized


def source_prefixes(joined: str) -> list[str]:
    """Префиксы источника по границам элементов: «a/b/c» -> [«a», «a/b», «a/b/c»]."""
    if not joined:
        return []
    elements = joined.split("/")
    return ["/".join(elements[:i]) for i in range(1, len(elements) + 1)]


def extension(value: str) -> str:
    """Расширение файла без точки в форме NFC; пустая строка — без расширения."""
    if "\0" in value:
        raise ValueError("must not contain the null character")
    try:
        value.encode()
    except UnicodeEncodeError:
        raise ValueError("must not contain unpaired surrogates") from None
    return unicodedata.normalize("NFC", value)


def client_name(value: str) -> str:
    """Проверяет название сервиса-пользователя в фильтре подписки."""
    cleaned = value.strip()
    if not cleaned or len(cleaned) > MAX_CLIENT_NAME_LENGTH:
        raise ValueError(f"client_name must be 1..{MAX_CLIENT_NAME_LENGTH} characters")
    if any(unicodedata.category(ch) in _FORBIDDEN_CATEGORIES for ch in cleaned):
        raise ValueError("client_name must not contain control characters")
    return cleaned
