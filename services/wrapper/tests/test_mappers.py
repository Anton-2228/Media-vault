import uuid
from datetime import UTC, datetime

import pytest

from wrapper.database.mappers import (
    FileLockMapper,
    HistoryEntryMapper,
    IndexEntryMapper,
    IndexStateMapper,
    IssuedIdMapper,
    NameReservationMapper,
    TokenMapper,
)
from wrapper.database.models import (
    FileLockModel,
    HistoryEntryModel,
    IndexEntryModel,
    IndexStateModel,
    IssuedIdModel,
    NameReservationModel,
    TokenModel,
)

NOW = datetime(2030, 1, 1, tzinfo=UTC)
ID = uuid.uuid4()


@pytest.mark.parametrize(
    ("mapper", "model", "columns"),
    [
        (IssuedIdMapper, IssuedIdModel, {"id": ID, "client_id": ID, "expires_at": NOW}),
        (
            NameReservationMapper,
            NameReservationModel,
            {"source": "a/b", "name": "x.jpg", "operation_id": ID},
        ),
        (FileLockMapper, FileLockModel, {"file_id": ID, "operation_id": ID}),
        (
            TokenMapper,
            TokenModel,
            {"token_hash": "0" * 64, "operation_id": ID, "file_id": ID, "used_at": NOW},
        ),
        (
            IndexEntryMapper,
            IndexEntryModel,
            {
                "file_id": ID,
                "source": "a/b",
                "name": "x.jpg",
                "extension": "jpg",
                "file_path": "file_storage/a/b/x.jpg",
                "metadata_path": "metadata/a/b/x.jpg.json",
                "size": 20 * 2**30,
                "sha256": "0" * 64,
                "added_by": ID,
                "modified_by": ID,
                "added_at": NOW,
                "modified_at": NOW,
            },
        ),
        (
            HistoryEntryMapper,
            HistoryEntryModel,
            {
                "file_id": ID,
                "operation_id": ID,
                "change_type": "added",
                "client_id": ID,
                "changed_at": NOW,
            },
        ),
        (
            IndexStateMapper,
            IndexStateModel,
            {"id": 1, "rebuilding": True, "updated_at": NOW},
        ),
    ],
)
def test_mapper_carries_every_column_of_the_model(mapper, model, columns: dict):
    # Колонки берутся из таблицы: новая колонка без поля в DTO уронит тест.
    assert set(columns) == {column.name for column in model.__table__.columns}

    assert mapper.to_dto(model(**columns)).model_dump() == columns
