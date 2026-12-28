from abc import ABC, abstractmethod
from uuid import UUID

from auth.database.dto import ApplicationDTO


class AuthDatabase(ABC):
    """Интерфейс модуля базы данных сервиса авторизации."""

    @abstractmethod
    def close(self) -> None:
        """Закрыть пул соединений с базой данных."""

    @abstractmethod
    def create_application(
        self, *, application_id: UUID, name: str, description: str
    ) -> ApplicationDTO:
        """Создать заявку в состоянии «ожидает».

        Бросает `ApplicationNameTakenError`, если название уже занято ожидающей заявкой.
        """

    @abstractmethod
    def get_application(self, application_id: UUID) -> ApplicationDTO:
        """Прочитать заявку по id. Бросает `ApplicationNotFoundError`, если ее нет."""
