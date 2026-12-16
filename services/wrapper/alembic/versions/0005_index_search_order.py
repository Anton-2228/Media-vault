"""Индекс под порядок выдачи поиска по индексу метаинформации

Revision ID: 0005
Revises: 0004
"""

from alembic import op

revision = "0005"
down_revision = "0004"


def upgrade() -> None:
    op.create_index("ix_metadata_index_added_at_file_id", "metadata_index", ["added_at", "file_id"])


def downgrade() -> None:
    op.drop_index("ix_metadata_index_added_at_file_id", "metadata_index")
