from uuid import UUID

from auth.database.dto import ApplicationState, ClientState


class DatabaseUnavailableError(Exception):
    """База данных недоступна или ответила ошибкой, не связанной с содержанием запроса."""


class ApplicationNotFoundError(Exception):
    """Заявка с указанным id не найдена."""

    def __init__(self, application_id: UUID) -> None:
        super().__init__(f"application {application_id} not found")
        self.application_id = application_id


class ApplicationNameTakenError(Exception):
    """Название сервиса-пользователя занято ожидающей заявкой или действующим сервисом."""

    def __init__(self, name: str) -> None:
        super().__init__(f"application name {name!r} is already taken")
        self.name = name


class ApplicationStateConflictError(Exception):
    """Переход заявки недоступен из ее текущего состояния."""

    def __init__(self, application_id: UUID, actual_state: ApplicationState) -> None:
        super().__init__(f"application {application_id} is in state {actual_state}")
        self.application_id = application_id
        self.actual_state = actual_state


class ClientNotFoundError(Exception):
    """Сервис-пользователь с указанным id не найден."""

    def __init__(self, client_id: UUID) -> None:
        super().__init__(f"client {client_id} not found")
        self.client_id = client_id


class ClientStateConflictError(Exception):
    """Запрошенное действие недоступно для текущего состояния сервиса-пользователя."""

    def __init__(self, client_id: UUID, actual_state: ClientState) -> None:
        super().__init__(f"client {client_id} is in state {actual_state}")
        self.client_id = client_id
        self.actual_state = actual_state
