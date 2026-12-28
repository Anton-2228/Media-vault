import logging
from dataclasses import dataclass
from uuid import UUID, uuid4

from auth.database.dto import ApplicationDTO, ApplicationState
from auth.database.interface import AuthDatabase
from auth.security import SecretHasher

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ApplicationStatusResult:
    """Результат запроса статуса заявки; учетные данные заполняются ровно один раз."""

    application: ApplicationDTO
    client_id: UUID | None = None
    secret: str | None = None


class ApplicationsService:
    """Бизнес-логика заявок на регистрацию сервисов-пользователей."""

    def __init__(self, database: AuthDatabase, hasher: SecretHasher) -> None:
        self._database = database
        self._hasher = hasher

    def submit(self, *, name: str, description: str) -> ApplicationDTO:
        """Подать заявку на регистрацию. Id заявки — случайный непредсказуемый UUID."""
        application = self._database.create_application(
            application_id=uuid4(),
            name=name,
            description=description,
        )
        logger.info("application submitted", extra={"application_id": application.id})
        return application

    def get_status(self, application_id: UUID) -> ApplicationStatusResult:
        """Получить статус заявки; при первом запросе после одобрения выдать секрет."""
        application = self._database.get_application(application_id)
        if application.state != ApplicationState.APPROVED:
            return ApplicationStatusResult(application=application)

        client_id = uuid4()
        secret = self._hasher.generate_secret()
        secret_hash = self._hasher.hash(secret)
        issued_application, client = self._database.issue_application(
            application_id=application_id,
            client_id=client_id,
            secret_hash=secret_hash,
        )
        if client is None:
            return ApplicationStatusResult(application=issued_application)

        logger.info(
            "client credentials issued",
            extra={"application_id": issued_application.id, "client_id": client.id},
        )
        return ApplicationStatusResult(
            application=issued_application,
            client_id=client.id,
            secret=secret,
        )

    def list_applications(self, *, state: ApplicationState | None = None) -> list[ApplicationDTO]:
        """Вернуть список заявок для администратора."""
        return self._database.list_applications(state=state)

    def approve(self, application_id: UUID) -> ApplicationDTO:
        """Одобрить ожидающую заявку."""
        application = self._database.approve_application(application_id)
        logger.info("application approved", extra={"application_id": application.id})
        return application

    def reject(self, application_id: UUID, *, reason: str) -> ApplicationDTO:
        """Отклонить ожидающую заявку с причиной."""
        application = self._database.reject_application(application_id, reason=reason)
        logger.info("application rejected", extra={"application_id": application.id})
        return application
