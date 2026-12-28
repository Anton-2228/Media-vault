from typing import Annotated

from fastapi import Depends, Request

from auth.applications import ApplicationsService
from auth.clients import ClientsService


def get_applications(request: Request) -> ApplicationsService:
    return request.app.state.applications


def get_clients(request: Request) -> ClientsService:
    return request.app.state.clients


ApplicationsDependency = Annotated[ApplicationsService, Depends(get_applications)]
ClientsDependency = Annotated[ClientsService, Depends(get_clients)]
