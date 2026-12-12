"""Выданные id, резервирования имен, блокировки файлов, индекс и история изменений

Revision ID: 0002
Revises: 0001
"""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"


def upgrade() -> None:
    op.create_table(
        "issued_operation_ids",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("client_id", sa.Uuid(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id", name="pk_issued_operation_ids"),
    )
    op.create_table(
        "name_reservations",
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("operation_id", sa.Uuid(), nullable=False),
        sa.PrimaryKeyConstraint("source", "name", name="pk_name_reservations"),
        sa.ForeignKeyConstraint(
            ["operation_id"], ["operations.id"], name="fk_name_reservations_operation_id_operations"
        ),
    )
    op.create_table(
        "file_locks",
        sa.Column("file_id", sa.Uuid(), nullable=False),
        sa.Column("operation_id", sa.Uuid(), nullable=False),
        sa.PrimaryKeyConstraint("file_id", name="pk_file_locks"),
        sa.ForeignKeyConstraint(
            ["operation_id"], ["operations.id"], name="fk_file_locks_operation_id_operations"
        ),
    )
    op.create_table(
        "metadata_index",
        sa.Column("file_id", sa.Uuid(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("extension", sa.Text(), nullable=False),
        sa.Column("file_path", sa.Text(), nullable=False),
        sa.Column("metadata_path", sa.Text(), nullable=False),
        sa.Column("size", sa.BigInteger(), nullable=False),
        sa.Column("sha256", sa.Text(), nullable=False),
        sa.Column("added_by", sa.Uuid(), nullable=False),
        sa.Column("modified_by", sa.Uuid(), nullable=False),
        sa.Column("added_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("modified_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("file_id", name="pk_metadata_index"),
        sa.UniqueConstraint("source", "name", name="uq_metadata_index_source_name"),
    )
    op.create_table(
        "file_history",
        sa.Column("file_id", sa.Uuid(), nullable=False),
        sa.Column("operation_id", sa.Uuid(), nullable=False),
        sa.Column("change_type", sa.Text(), nullable=False),
        sa.Column("client_id", sa.Uuid(), nullable=False),
        sa.Column("changed_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("file_id", "operation_id", name="pk_file_history"),
        sa.ForeignKeyConstraint(
            ["file_id"],
            ["metadata_index.file_id"],
            name="fk_file_history_file_id_metadata_index",
            ondelete="CASCADE",
        ),
    )


def downgrade() -> None:
    op.drop_table("file_history")
    op.drop_table("metadata_index")
    op.drop_table("file_locks")
    op.drop_table("name_reservations")
    op.drop_table("issued_operation_ids")
