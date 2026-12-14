"""Политика доступа к файлам (раздел «ПОЛИТИКА ДОСТУПА К ФАЙЛАМ» спецификации).

Политики пока нет: любой зарегистрированный и не заблокированный сервис-пользователь может
выполнить любое действие. Проверка все равно вынесена сюда, чтобы политику (владелец файла,
роли, ACL) можно было добавить, не трогая эндпоинты.
"""

from abc import ABC, abstractmethod
from collections.abc import Collection
from uuid import UUID

from access.wrapper_client import OperationType


class AccessPolicy(ABC):
    @abstractmethod
    def allows(self, client_id: UUID, action: OperationType, file_ids: Collection[UUID]) -> bool:
        """Можно ли сервису-пользователю выполнить действие над существующими файлами.

        `file_ids` пуст для загрузки нового файла и для запросов без конкретных файлов.
        """


class AllowAllPolicy(AccessPolicy):
    def allows(self, client_id: UUID, action: OperationType, file_ids: Collection[UUID]) -> bool:
        return True
