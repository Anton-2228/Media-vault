import logging
from uuid import UUID, uuid4

from auth.database.dto import ApplicationDTO
from auth.database.interface import AuthDatabase

logger = logging.getLogger(__name__)


class ApplicationsService:
    """Бизнес-логика заявок на регистрацию сервисов-пользователей."""

    def __init__(self, database: AuthDatabase) -> None:
        self._database = database

    def submit(self, *, name: str, description: str) -> ApplicationDTO:
        """Подать заявку на регистрацию. Id заявки — случайный непредсказуемый UUID."""
        application = self._database.create_application(
            application_id=uuid4(),
            name=name,
            description=description,
        )
        logger.info("application submitted", extra={"application_id": application.id})
        return application

    def get_status(self, application_id: UUID) -> ApplicationDTO:
        """Получить текущее состояние заявки по ее id."""
        return self._database.get_application(application_id)
