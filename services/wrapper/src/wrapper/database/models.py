from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    MetaData,
    Text,
    UniqueConstraint,
    false,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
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


class OperationModel(Base):
    __tablename__ = "operations"
    # Выборки периодических задач идут по состоянию и времени в нем.
    __table_args__ = (Index("ix_operations_state_state_changed_at", "state", "state_changed_at"),)

    id: Mapped[UUID] = mapped_column(primary_key=True)
    type: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text)
    version: Mapped[int]
    params: Mapped[dict[str, Any]] = mapped_column(JSONB)
    client_id: Mapped[UUID]
    client_name: Mapped[str] = mapped_column(Text)
    deadline: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    state_changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    # Служебные поля сервиса доступа к файлам: в машину состояний не входят.
    # Попытки отката, закончившиеся ошибкой шага.
    attempts: Mapped[int] = mapped_column(server_default=text("0"))
    # Повторные отправки задания в текущем состоянии: по ним растет интервал. Переход сбрасывает.
    resends: Mapped[int] = mapped_column(server_default=text("0"))
    # Время следующей попытки в текущем состоянии. Переход сбрасывает.
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    trash_cleaned: Mapped[bool] = mapped_column(server_default=false())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class StepModel(Base):
    """Записи только добавляются: сервис нигде не изменяет и не удаляет шаг."""

    __tablename__ = "operation_steps"
    __table_args__ = (UniqueConstraint("operation_id", "number"),)

    id: Mapped[UUID] = mapped_column(primary_key=True)
    operation_id: Mapped[UUID] = mapped_column(ForeignKey("operations.id"))
    number: Mapped[int]
    data: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class IssuedIdModel(Base):
    """Id изменяющей операции, выданный заранее. Удаляется, когда операция с ним создана."""

    __tablename__ = "issued_operation_ids"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    client_id: Mapped[UUID]
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class NameReservationModel(Base):
    """Имя занято операцией, пока она жива. Ключ тот же, что уникальный ключ индекса."""

    __tablename__ = "name_reservations"

    source: Mapped[str] = mapped_column(Text, primary_key=True)
    name: Mapped[str] = mapped_column(Text, primary_key=True)
    operation_id: Mapped[UUID] = mapped_column(ForeignKey("operations.id"))


class FileLockModel(Base):
    """Над файлом идет изменяющая операция. К блокировке сервиса-пользователя не относится."""

    __tablename__ = "file_locks"

    file_id: Mapped[UUID] = mapped_column(primary_key=True)
    operation_id: Mapped[UUID] = mapped_column(ForeignKey("operations.id"))


class TokenModel(Base):
    """Одноразовый токен операции. Хранится хеш: копия базы не дает действующих токенов."""

    __tablename__ = "one_time_tokens"

    token_hash: Mapped[str] = mapped_column(Text, primary_key=True)
    operation_id: Mapped[UUID] = mapped_column(ForeignKey("operations.id"))
    # Файл, который токен позволяет скачать. У токена загрузки файла нет.
    file_id: Mapped[UUID | None]
    # Момент расхода токена скачивания. Израсходованный токен — идущая передача: строку удаляет
    # конец передачи или завершение операции.
    used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class IndexEntryModel(Base):
    """Индексная запись: часть метаинформации из json, нужная фильтрам и поиску по id."""

    __tablename__ = "metadata_index"
    # Поиск отдает записи страницами в порядке даты добавления, затем id файла.
    __table_args__ = (
        UniqueConstraint("source", "name"),
        Index("ix_metadata_index_added_at_file_id", "added_at", "file_id"),
        # Поиск по префиксу источника: LIKE берет индекс только с этим классом операторов.
        Index("ix_metadata_index_source", "source", postgresql_ops={"source": "text_pattern_ops"}),
    )

    file_id: Mapped[UUID] = mapped_column(primary_key=True)
    source: Mapped[str] = mapped_column(Text)
    name: Mapped[str] = mapped_column(Text)
    extension: Mapped[str] = mapped_column(Text)
    file_path: Mapped[str] = mapped_column(Text)
    metadata_path: Mapped[str] = mapped_column(Text)
    size: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(Text)
    added_by: Mapped[UUID]
    modified_by: Mapped[UUID]
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    modified_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class HistoryEntryModel(Base):
    """Строка истории изменений файла, по одной на запись истории в его json."""

    __tablename__ = "file_history"

    # История выводится из json и без индексной записи смысла не имеет.
    file_id: Mapped[UUID] = mapped_column(
        ForeignKey("metadata_index.file_id", ondelete="CASCADE"), primary_key=True
    )
    # Без внешнего ключа: после сканирования хранилища операций из истории в базе нет.
    operation_id: Mapped[UUID] = mapped_column(primary_key=True)
    change_type: Mapped[str] = mapped_column(Text)
    client_id: Mapped[UUID]
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class IndexStateModel(Base):
    """Единственная строка с признаком идущего построения индекса сканированием."""

    __tablename__ = "index_state"
    __table_args__ = (CheckConstraint("id = 1", name="ck_index_state_singleton"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    rebuilding: Mapped[bool] = mapped_column(server_default=false())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
