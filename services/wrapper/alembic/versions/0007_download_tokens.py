"""Токены скачивания: привязка к файлу и отметка о расходе

Revision ID: 0007
Revises: 0006
"""

import sqlalchemy as sa
from alembic import op

revision = "0007"
down_revision = "0006"


def upgrade() -> None:
    op.add_column("one_time_tokens", sa.Column("file_id", sa.Uuid(), nullable=True))
    op.add_column(
        "one_time_tokens", sa.Column("used_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("one_time_tokens", "used_at")
    op.drop_column("one_time_tokens", "file_id")
