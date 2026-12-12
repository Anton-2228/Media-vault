from typing import Annotated

from fastapi import Depends, Request

from wrapper.database.interface import Database
from wrapper.storage.interface import Storage


def get_database(request: Request) -> Database:
    return request.app.state.database


def get_storage(request: Request) -> Storage:
    return request.app.state.storage


DatabaseDependency = Annotated[Database, Depends(get_database)]
StorageDependency = Annotated[Storage, Depends(get_storage)]
