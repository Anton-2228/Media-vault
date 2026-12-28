from auth.database.dto import ApplicationDTO
from auth.database.models import ApplicationModel


class ApplicationMapper:
    """Преобразование между ORM-моделью и DTO заявки."""

    @staticmethod
    def to_dto(model: ApplicationModel) -> ApplicationDTO:
        return ApplicationDTO.model_validate(model)
