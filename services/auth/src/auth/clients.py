from auth.database.dto import ClientDTO, ClientState
from auth.database.interface import AuthDatabase


class ClientsService:
    """Бизнес-логика зарегистрированных сервисов-пользователей."""

    def __init__(self, database: AuthDatabase) -> None:
        self._database = database

    def list_clients(self, *, state: ClientState | None = None) -> list[ClientDTO]:
        """Вернуть список сервисов-пользователей с необязательным фильтром по состоянию."""
        return self._database.list_clients(state=state)
