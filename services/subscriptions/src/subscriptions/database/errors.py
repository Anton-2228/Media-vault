from uuid import UUID


class DatabaseUnavailableError(Exception):
    """База данных недоступна или ответила ошибкой, не связанной с содержанием запроса."""


class SubscriptionNotFoundError(Exception):
    """Подписка с указанным id не найдена или принадлежит другому сервису-пользователю."""

    def __init__(self, subscription_id: UUID) -> None:
        super().__init__(f"subscription {subscription_id} not found")
        self.subscription_id = subscription_id
