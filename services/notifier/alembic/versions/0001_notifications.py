"""Таблица уведомлений сервиса-нотифайера и расписания ретраев.

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None


def upgrade() -> None:
    op.create_table(
        "notifications",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("subscriber_id", sa.Uuid(), nullable=False),
        sa.Column("type", sa.Text(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("state", sa.Text(), nullable=False),
        sa.Column(
            "received_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("retry_interval_seconds", sa.BigInteger(), nullable=False),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("id", name="pk_notifications"),
        sa.CheckConstraint("type <> ''", name="ck_notifications_non_empty_type"),
        sa.CheckConstraint(
            "jsonb_typeof(payload) = 'object'",
            name="ck_notifications_payload_is_object",
        ),
        sa.CheckConstraint(
            "state IN ('pending', 'delivered', 'undelivered', 'cancelled')",
            name="ck_notifications_valid_state",
        ),
        sa.CheckConstraint(
            "retry_interval_seconds > 0",
            name="ck_notifications_positive_retry_interval",
        ),
    )
    op.create_index(
        "ix_notifications_pending_subscriber_next_attempt",
        "notifications",
        ["subscriber_id", "next_attempt_at"],
        postgresql_where=sa.text("state = 'pending'"),
    )
    op.create_index(
        "ix_notifications_pending_next_attempt",
        "notifications",
        ["next_attempt_at", "subscriber_id"],
        postgresql_where=sa.text("state = 'pending'"),
    )
    op.create_index(
        "ix_notifications_pending_received_at",
        "notifications",
        ["received_at"],
        postgresql_where=sa.text("state = 'pending'"),
    )
    op.create_index("ix_notifications_state", "notifications", ["state"])


def downgrade() -> None:
    op.drop_index("ix_notifications_state", table_name="notifications")
    op.drop_index("ix_notifications_pending_received_at", table_name="notifications")
    op.drop_index("ix_notifications_pending_next_attempt", table_name="notifications")
    op.drop_index("ix_notifications_pending_subscriber_next_attempt", table_name="notifications")
    op.drop_table("notifications")
