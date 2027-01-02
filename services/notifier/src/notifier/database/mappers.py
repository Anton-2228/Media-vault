from typing import Any
from uuid import UUID

from notifier.database.dto import NotificationDTO, NotificationState
from notifier.database.models import NotificationModel


class NotificationMapper:
    """Преобразование между ORM-моделью и DTO уведомления."""

    @staticmethod
    def to_dto(model: NotificationModel) -> NotificationDTO:
        return NotificationDTO(
            id=model.id,
            subscriber_id=model.subscriber_id,
            type=model.type,
            payload=model.payload,
            state=NotificationState(model.state),
            received_at=model.received_at,
            next_attempt_at=model.next_attempt_at,
            retry_interval_seconds=model.retry_interval_seconds,
            attempts=model.attempts,
            updated_at=model.updated_at,
        )

    @staticmethod
    def to_model(
        *,
        notification_id: UUID,
        subscriber_id: UUID,
        notification_type: str,
        payload: dict[str, Any],
        retry_interval_seconds: int,
        state: NotificationState = NotificationState.PENDING,
    ) -> NotificationModel:
        return NotificationModel(
            id=notification_id,
            subscriber_id=subscriber_id,
            type=notification_type,
            payload=payload,
            state=state,
            retry_interval_seconds=retry_interval_seconds,
            attempts=0,
        )
