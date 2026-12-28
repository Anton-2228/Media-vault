from uuid import UUID


class DatabaseUnavailableError(Exception):
    """База данных недоступна или ответила ошибкой, не связанной с содержанием запроса."""


class ApplicationNotFoundError(Exception):
    """Заявка с указанным id не найдена."""

    def __init__(self, application_id: UUID) -> None:
        super().__init__(f"application {application_id} not found")
        self.application_id = application_id


class ApplicationNameTakenError(Exception):
    """Название сервиса-пользователя уже занято другой ожидающей заявкой."""

    def __init__(self, name: str) -> None:
        super().__init__(f"application name {name!r} is already taken")
        self.name = name
