"""Таблица исходящих поручений и причина отзыва сервиса-пользователя

Revision ID: 0004
Revises: 0003
"""

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"


def _now_col(name: str) -> sa.Column:
    return sa.Column(
        name, sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
    )


def upgrade() -> None:
    op.add_column("clients", sa.Column("revocation_reason", sa.Text(), nullable=True))
    op.create_table(
        "outbox_orders",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("target", sa.Text(), nullable=False),
        sa.Column("action", sa.Text(), nullable=False),
        sa.Column("client_id", sa.Uuid(), nullable=False),
        sa.Column("client_name", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), nullable=False),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        _now_col("next_attempt_at"),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        _now_col("created_at"),
        _now_col("updated_at"),
        sa.ForeignKeyConstraint(
            ["client_id"], ["clients.id"], name="fk_outbox_orders_client_id_clients"
        ),
        sa.PrimaryKeyConstraint("id", name="pk_outbox_orders"),
    )
    op.create_index(
        "ix_outbox_orders_pending_next_attempt",
        "outbox_orders",
        ["next_attempt_at"],
        postgresql_where=sa.text("state = 'pending'"),
    )
    op.create_index("ix_outbox_orders_created_at", "outbox_orders", ["created_at"])


def downgrade() -> None:
    op.drop_index("ix_outbox_orders_created_at", table_name="outbox_orders")
    op.drop_index("ix_outbox_orders_pending_next_attempt", table_name="outbox_orders")
    op.drop_table("outbox_orders")
    op.drop_column("clients", "revocation_reason")
