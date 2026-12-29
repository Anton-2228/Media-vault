from typing import Annotated

from fastapi import Depends, Request

from auth.admins import AdminsService
from auth.applications import ApplicationsService
from auth.clients import ClientsService
from auth.tokens import TokensService


def get_applications(request: Request) -> ApplicationsService:
    return request.app.state.applications


def get_clients(request: Request) -> ClientsService:
    return request.app.state.clients


def get_admins(request: Request) -> AdminsService:
    return request.app.state.admins


def get_tokens(request: Request) -> TokensService:
    return request.app.state.tokens


ApplicationsDependency = Annotated[ApplicationsService, Depends(get_applications)]
ClientsDependency = Annotated[ClientsService, Depends(get_clients)]
AdminsDependency = Annotated[AdminsService, Depends(get_admins)]
TokensDependency = Annotated[TokensService, Depends(get_tokens)]
