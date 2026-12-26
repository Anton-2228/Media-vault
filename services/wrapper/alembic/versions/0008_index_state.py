"""Состояние построения индекса метаинформации

Revision ID: 0008
Revises: 0007
"""

import sqlalchemy as sa
from alembic import op

revision = "0008"
down_revision = "0007"


def upgrade() -> None:
    op.create_table(
        "index_state",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("rebuilding", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint("id = 1", name="ck_index_state_singleton"),
        sa.PrimaryKeyConstraint("id", name="pk_index_state"),
    )
    op.execute("INSERT INTO index_state (id, rebuilding) VALUES (1, false)")


def downgrade() -> None:
    op.drop_table("index_state")
