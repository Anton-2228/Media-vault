from datetime import datetime
from uuid import UUID

from sqlalchemy import DateTime, Index, Integer, MetaData, Text, func, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    # Имена ограничений фиксированы, чтобы миграции могли на них ссылаться.
    metadata = MetaData(
        naming_convention={
            "pk": "pk_%(table_name)s",
            "uq": "uq_%(table_name)s_%(column_0_N_name)s",
            "fk": "fk_%(table_name)s_%(column_0_N_name)s_%(referred_table_name)s",
        }
    )


class ApplicationModel(Base):
    """Заявка на регистрацию сервиса-пользователя."""

    __tablename__ = "applications"
    # Название удерживается, пока заявка ожидает рассмотрения или ждет выдачи учетных данных.
    __table_args__ = (
        Index(
            "uq_applications_active_name",
            "name",
            unique=True,
            postgresql_where=text("state IN ('pending', 'approved')"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(Text)
    description: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text)
    rejection_reason: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ClientModel(Base):
    """Зарегистрированный сервис-пользователь."""

    __tablename__ = "clients"
    # Название уникально среди действующих (не отозванных) сервисов-пользователей.
    __table_args__ = (
        Index(
            "uq_clients_active_name",
            "name",
            unique=True,
            postgresql_where=text("state <> 'revoked'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(Text)
    description: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text)
    secret_hash: Mapped[str | None] = mapped_column(Text)
    token_version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class AdminModel(Base):
    """Учетная запись администратора системы."""

    __tablename__ = "admins"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    username: Mapped[str] = mapped_column(Text, unique=True)
    password_hash: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
