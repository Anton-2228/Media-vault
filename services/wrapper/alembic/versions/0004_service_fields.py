"""Служебные поля сервиса доступа и индекс для выборок периодических задач

Revision ID: 0004
Revises: 0003
"""

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"


def upgrade() -> None:
    op.add_column(
        "operations",
        sa.Column("resends", sa.Integer(), server_default=sa.text("0"), nullable=False),
    )
    op.add_column(
        "operations",
        sa.Column("trash_cleaned", sa.Boolean(), server_default=sa.false(), nullable=False),
    )
    op.create_index(
        "ix_operations_state_state_changed_at", "operations", ["state", "state_changed_at"]
    )


def downgrade() -> None:
    op.drop_index("ix_operations_state_state_changed_at", "operations")
    op.drop_column("operations", "trash_cleaned")
    op.drop_column("operations", "resends")
