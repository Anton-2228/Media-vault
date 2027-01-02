"""Обработка исходящих поручений сервиса авторизации о блокировке и отзыве регистрации."""

import logging
from enum import StrEnum
from uuid import UUID

from notifier.database.interface import NotifierDatabase
from notifier.signals import SignalPublisher, SignalPublishError

logger = logging.getLogger(__name__)


class AuthOrderAction(StrEnum):
    """Действия входящих поручений сервиса авторизации, поддерживаемые сервисом-нотифайером."""

    BLOCK = "block"
    REVOKE = "revoke"


class AuthOrderService:
    """Выполняет поручения `auth`: отменяет уведомления отозванного и закрывает его соединения."""

    def __init__(self, database: NotifierDatabase, signals: SignalPublisher) -> None:
        self._database = database
        self._signals = signals

    def handle_order(
        self, *, order_id: UUID, action: AuthOrderAction, client_id: UUID, client_name: str
    ) -> None:
        """Выполнить поручение; при недоступности БД или Redis бросить ошибку без подтверждения."""
        ctx: dict[str, object] = {
            "order_id": str(order_id),
            "client_id": str(client_id),
            "action": action.value,
        }
        cancelled = 0
        if action is AuthOrderAction.REVOKE:
            # Отмена в БД идемпотентна и идет до сигнала, чтобы новые отправки уже не взяли записи.
            cancelled = self._database.cancel_pending_notifications(client_id)

        try:
            self._signals.publish_close_connections(client_id)
        except SignalPublishError as error:
            logger.error(
                "failed to publish close-connections signal for auth order",
                extra=ctx | {"error": str(error)},
            )
            raise

        extra = ctx | (
            {"cancelled_notifications": cancelled} if action is AuthOrderAction.REVOKE else {}
        )
        logger.info("auth order processed", extra=extra)
