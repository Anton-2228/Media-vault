from auth.database.dto import ApplicationDTO, ClientDTO
from auth.database.models import ApplicationModel, ClientModel


class ApplicationMapper:
    """Преобразование между ORM-моделью и DTO заявки."""

    @staticmethod
    def to_dto(model: ApplicationModel) -> ApplicationDTO:
        return ApplicationDTO.model_validate(model)


class ClientMapper:
    """Преобразование между ORM-моделью и DTO сервиса-пользователя."""

    @staticmethod
    def to_dto(model: ClientModel) -> ClientDTO:
        return ClientDTO.model_validate(model)
