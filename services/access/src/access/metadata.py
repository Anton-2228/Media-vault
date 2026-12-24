"""Проверка пользовательской метаинформации: json-объект, который система сохранит без потерь и
сможет отдать (раздел «ИНДЕКС МЕТАИНФОРМАЦИИ» спецификации)."""

import math
import unicodedata
from typing import Annotated

from pydantic import AfterValidator

# Сам объект — первый уровень. Pydantic не отдает ответ глубже 255 уровней, а операция, событие и
# ответ на запрос метаинформации добавляют к вложенности объекта свою.
MAX_DEPTH = 64


def text(value: str) -> str:
    """Строка, которую можно сохранить: PostgreSQL не хранит нулевой символ, а одиночный суррогат
    (обрезанный посередине эмодзи) не кодируется в UTF-8."""
    if "\0" in value:
        raise ValueError("must not contain the null character")
    try:
        value.encode()
    except UnicodeEncodeError:
        raise ValueError("must not contain unpaired surrogates") from None
    return value


# Расширение файла без точки, приведенное к NFC. Пустая строка — файл без расширения.
Extension = Annotated[
    str,
    AfterValidator(text),
    AfterValidator(lambda value: unicodedata.normalize("NFC", value)),
]


def storable[T](value: T, level: int = 1) -> T:
    """Значение json без строк, чисел и вложенности, которых система не сохранит."""
    if isinstance(value, str):
        text(value)
    elif isinstance(value, float) and not math.isfinite(value):
        # NaN — не json, а 1e999 не помещается в число: оба молча стали бы null.
        raise ValueError("numbers must be finite")
    elif isinstance(value, dict | list):
        if level > MAX_DEPTH:
            raise ValueError(f"must not be nested deeper than {MAX_DEPTH} levels")
        items = value
        if isinstance(value, dict):
            for key in value:
                text(key)
            items = value.values()
        for item in items:
            storable(item, level + 1)
    return value
