"""Счетчик попыток отправки уведомлений для точного подсчета ретраев.

Revision ID: 0002
Revises: 0001
"""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"


def upgrade() -> None:
    op.add_column(
        "notifications",
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
    )
    op.create_check_constraint(
        "ck_notifications_non_negative_attempts", "notifications", "attempts >= 0"
    )


def downgrade() -> None:
    op.drop_constraint("ck_notifications_non_negative_attempts", "notifications", type_="check")
    op.drop_column("notifications", "attempts")
