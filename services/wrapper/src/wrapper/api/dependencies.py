from typing import Annotated

from fastapi import Depends, Request

from wrapper.access_client import TransferReporter
from wrapper.database.interface import Database
from wrapper.storage.interface import Storage


def get_database(request: Request) -> Database:
    return request.app.state.database


def get_storage(request: Request) -> Storage:
    return request.app.state.storage


def get_reporter(request: Request) -> TransferReporter:
    return request.app.state.reporter


DatabaseDependency = Annotated[Database, Depends(get_database)]
StorageDependency = Annotated[Storage, Depends(get_storage)]
ReporterDependency = Annotated[TransferReporter, Depends(get_reporter)]
