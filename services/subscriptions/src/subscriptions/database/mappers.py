from uuid import UUID

from subscriptions.database.dto import ChangeType, SubscriptionDTO, SubscriptionFilters
from subscriptions.database.models import SubscriptionModel


class SubscriptionMapper:
    """Преобразование между ORM-моделью и DTO подписки."""

    @staticmethod
    def to_dto(model: SubscriptionModel) -> SubscriptionDTO:
        filters = SubscriptionFilters(
            client_id=model.filter_client_id,
            client_name=model.filter_client_name,
            source=model.filter_source,
            extension=model.filter_extension,
        )
        return SubscriptionDTO(
            id=model.id,
            subscriber_id=model.subscriber_id,
            change_type=ChangeType(model.change_type),
            filters=filters,
            created_at=model.created_at,
            updated_at=model.updated_at,
        )

    @staticmethod
    def to_model(
        *,
        subscription_id: UUID,
        subscriber_id: UUID,
        change_type: ChangeType,
        filters: SubscriptionFilters,
    ) -> SubscriptionModel:
        return SubscriptionModel(
            id=subscription_id,
            subscriber_id=subscriber_id,
            change_type=change_type,
            filter_client_id=filters.client_id,
            filter_client_name=filters.client_name,
            filter_source=filters.source,
            filter_extension=filters.extension,
        )
