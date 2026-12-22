"""Допустимые переходы операции по машине состояний из раздела «ОПЕРАЦИИ» спецификации.

Какой из допустимых переходов сделать, решает владелец состояния. Обертка только отказывает в
переходе, которого в машине состояний нет: ошибка вызывающего не уведет операцию туда, откуда
ее не вывести.
"""

from wrapper.database.dto import OperationState as S
from wrapper.database.dto import OperationType as T

_MUTATING = frozenset(type for type in T if type.mutating)
_WITH_TRANSFER = frozenset({T.UPLOAD, T.REPLACE})
_INSTANT = frozenset({T.METADATA_CHANGE, T.DELETE})
_READS = frozenset({T.DOWNLOAD, T.METADATA_QUERY, T.SOURCE_LISTING})

FINAL_STATES = frozenset({S.COMPLETED, S.ROLLED_BACK, S.FAILED})

ALLOWED_TRANSITIONS: dict[tuple[S, S], frozenset[T]] = {
    (S.CREATED, S.UPLOADING): _WITH_TRANSFER,
    (S.CREATED, S.PROCESSING): _INSTANT,
    # По крайнему сроку «создана»: изменяющие откатываются, скачивание завершается.
    (S.CREATED, S.ROLLING_BACK): _MUTATING,
    (S.CREATED, S.COMPLETED): _READS,
    # Чтение отклонено после создания операции или запрос, который его вел, оборвался.
    (S.CREATED, S.FAILED): _READS,
    (S.UPLOADING, S.PROCESSING): _WITH_TRANSFER,
    (S.UPLOADING, S.ROLLING_BACK): _WITH_TRANSFER,
    (S.PROCESSING, S.PROCESSED): _MUTATING,
    (S.PROCESSING, S.PROCESSING_FAILED): _MUTATING,
    (S.PROCESSED, S.COMPLETED): _MUTATING,
    (S.PROCESSING_FAILED, S.ROLLING_BACK): _MUTATING,
    (S.ROLLING_BACK, S.STEPS_ROLLED_BACK): _MUTATING,
    # Шагов сервиса обработки нет: сервис доступа минует «шаги откачены».
    (S.ROLLING_BACK, S.ROLLED_BACK): _MUTATING,
    (S.STEPS_ROLLED_BACK, S.ROLLED_BACK): _MUTATING,
} | {
    # Исчерпаны попытки отката или база знаний восстановлена из копии (команда оператора).
    (state, S.NEEDS_INTERVENTION): frozenset(T)
    for state in S
    if state not in FINAL_STATES and state != S.NEEDS_INTERVENTION
}


def allowed_types(from_state: S, to_state: S) -> frozenset[T]:
    """Типы операций, для которых переход есть в машине состояний."""
    return ALLOWED_TRANSITIONS.get((from_state, to_state), frozenset())
