from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, Index, MetaData, Text, func, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    # Имена ограничений фиксированы, чтобы миграции могли на них ссылаться.
    metadata = MetaData(
        naming_convention={
            "pk": "pk_%(table_name)s",
            "uq": "uq_%(table_name)s_%(column_0_N_name)s",
            "fk": "fk_%(table_name)s_%(column_0_N_name)s_%(referred_table_name)s",
        }
    )


class SubscriptionModel(Base):
    """Подписка сервиса-пользователя на изменения в файловом хранилище."""

    __tablename__ = "subscriptions"
    __table_args__ = (
        # Фильтр по автору изменения задается либо по id, либо по названию, но не оба сразу.
        CheckConstraint(
            "NOT (filter_client_id IS NOT NULL AND filter_client_name IS NOT NULL)",
            name="ck_subscriptions_single_client_filter",
        ),
        CheckConstraint(
            "filter_client_name IS NULL OR filter_client_name <> ''",
            name="ck_subscriptions_non_empty_client_name",
        ),
        CheckConstraint(
            "filter_source IS NULL OR filter_source <> ''",
            name="ck_subscriptions_non_empty_source",
        ),
        # Просмотр и удаление всех подписок подписчика.
        Index("ix_subscriptions_subscriber_id", "subscriber_id"),
        # Подбор подписок по виду изменения при обработке события.
        Index("ix_subscriptions_change_type", "change_type"),
        # Поиск подписок на отозванный сервис-пользователь по id и по названию.
        Index(
            "ix_subscriptions_filter_client_id",
            "filter_client_id",
            postgresql_where=text("filter_client_id IS NOT NULL"),
        ),
        Index(
            "ix_subscriptions_filter_client_name",
            "filter_client_name",
            postgresql_where=text("filter_client_name IS NOT NULL"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    subscriber_id: Mapped[UUID]
    change_type: Mapped[str] = mapped_column(Text)
    filter_client_id: Mapped[UUID | None]
    filter_client_name: Mapped[str | None] = mapped_column(Text)
    filter_source: Mapped[str | None] = mapped_column(Text)
    filter_extension: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
