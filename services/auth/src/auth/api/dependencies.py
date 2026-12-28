from typing import Annotated

from fastapi import Depends, Request

from auth.applications import ApplicationsService


def get_applications(request: Request) -> ApplicationsService:
    return request.app.state.applications


ApplicationsDependency = Annotated[ApplicationsService, Depends(get_applications)]
