"""Индекс под поиск по префиксу источника

Revision ID: 0006
Revises: 0005
"""

from alembic import op

revision = "0006"
down_revision = "0005"


def upgrade() -> None:
    op.create_index(
        "ix_metadata_index_source",
        "metadata_index",
        ["source"],
        postgresql_ops={"source": "text_pattern_ops"},
    )


def downgrade() -> None:
    op.drop_index("ix_metadata_index_source", "metadata_index")
