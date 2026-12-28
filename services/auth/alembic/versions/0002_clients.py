"""Таблица сервисов-пользователей и удержание имени одобренной заявки

Revision ID: 0002
Revises: 0001
"""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"


def upgrade() -> None:
    op.create_index(
        "uq_applications_active_name",
        "applications",
        ["name"],
        unique=True,
        postgresql_where=sa.text("state IN ('pending', 'approved')"),
    )
    op.drop_index("uq_applications_pending_name", table_name="applications")

    op.create_table(
        "clients",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), nullable=False),
        sa.Column("secret_hash", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("id", name="pk_clients"),
    )
    op.create_index(
        "uq_clients_active_name",
        "clients",
        ["name"],
        unique=True,
        postgresql_where=sa.text("state <> 'revoked'"),
    )


def downgrade() -> None:
    op.drop_index("uq_clients_active_name", table_name="clients")
    op.drop_table("clients")
    op.create_index(
        "uq_applications_pending_name",
        "applications",
        ["name"],
        unique=True,
        postgresql_where=sa.text("state = 'pending'"),
    )
    op.drop_index("uq_applications_active_name", table_name="applications")
