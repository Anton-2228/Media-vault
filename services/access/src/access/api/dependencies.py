from typing import Annotated

from fastapi import Depends, Header, Request

from access.api.schemas import ClientHeaders
from access.operations import Client, OperationsService
from access.queries import MetadataQueries
from access.settings import Settings
from access.transfers import TransfersService


def get_service(request: Request) -> OperationsService:
    return request.app.state.service


def get_queries(request: Request) -> MetadataQueries:
    return request.app.state.queries


def get_transfers(request: Request) -> TransfersService:
    return request.app.state.transfers


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_client(headers: Annotated[ClientHeaders, Header()]) -> Client:
    return Client(id=headers.x_client_id, name=headers.x_client_name)


ServiceDependency = Annotated[OperationsService, Depends(get_service)]
QueriesDependency = Annotated[MetadataQueries, Depends(get_queries)]
TransfersDependency = Annotated[TransfersService, Depends(get_transfers)]
SettingsDependency = Annotated[Settings, Depends(get_settings)]
ClientDependency = Annotated[Client, Depends(get_client)]
