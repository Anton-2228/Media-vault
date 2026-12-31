"""Таблица подписок сервисов-пользователей на изменения в файловом хранилище.

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op

revision = "0001"
down_revision = None


def upgrade() -> None:
    op.create_table(
        "subscriptions",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("subscriber_id", sa.Uuid(), nullable=False),
        sa.Column("change_type", sa.Text(), nullable=False),
        sa.Column("filter_client_id", sa.Uuid(), nullable=True),
        sa.Column("filter_client_name", sa.Text(), nullable=True),
        sa.Column("filter_source", sa.Text(), nullable=True),
        sa.Column("filter_extension", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("id", name="pk_subscriptions"),
        sa.CheckConstraint(
            "NOT (filter_client_id IS NOT NULL AND filter_client_name IS NOT NULL)",
            name="ck_subscriptions_single_client_filter",
        ),
        sa.CheckConstraint(
            "filter_client_name IS NULL OR filter_client_name <> ''",
            name="ck_subscriptions_non_empty_client_name",
        ),
        sa.CheckConstraint(
            "filter_source IS NULL OR filter_source <> ''",
            name="ck_subscriptions_non_empty_source",
        ),
    )
    op.create_index("ix_subscriptions_subscriber_id", "subscriptions", ["subscriber_id"])
    op.create_index("ix_subscriptions_change_type", "subscriptions", ["change_type"])
    op.create_index(
        "ix_subscriptions_filter_client_id",
        "subscriptions",
        ["filter_client_id"],
        postgresql_where=sa.text("filter_client_id IS NOT NULL"),
    )
    op.create_index(
        "ix_subscriptions_filter_client_name",
        "subscriptions",
        ["filter_client_name"],
        postgresql_where=sa.text("filter_client_name IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_subscriptions_filter_client_name", table_name="subscriptions")
    op.drop_index("ix_subscriptions_filter_client_id", table_name="subscriptions")
    op.drop_index("ix_subscriptions_change_type", table_name="subscriptions")
    op.drop_index("ix_subscriptions_subscriber_id", table_name="subscriptions")
    op.drop_table("subscriptions")
