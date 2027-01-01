from uuid import UUID


class DatabaseUnavailableError(Exception):
    """База данных недоступна или ответила ошибкой, не связанной с содержанием запроса."""


class NotificationNotFoundError(Exception):
    """Уведомление с указанным id не найдено."""

    def __init__(self, notification_id: UUID) -> None:
        super().__init__(f"notification {notification_id} not found")
        self.notification_id = notification_id
