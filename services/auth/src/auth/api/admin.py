from uuid import UUID

from fastapi import APIRouter

from auth.api.dependencies import AdminsDependency, ApplicationsDependency, ClientsDependency
from auth.api.schemas import (
    AdminLoginRequest,
    AdminLoginResponse,
    ApplicationAdminResponse,
    ApplicationsListResponse,
    ClientAdminResponse,
    ClientsListResponse,
    RejectApplicationRequest,
)
from auth.database.dto import ApplicationState, ClientState

router = APIRouter(prefix="/admin")


@router.post("/login", response_model=AdminLoginResponse)
def admin_login(body: AdminLoginRequest, service: AdminsDependency) -> AdminLoginResponse:
    admin = service.authenticate(username=body.username, password=body.password)
    return AdminLoginResponse.from_dto(admin)


@router.get("/applications", response_model=ApplicationsListResponse)
def list_applications(
    service: ApplicationsDependency,
    state: ApplicationState | None = None,
) -> ApplicationsListResponse:
    applications = service.list_applications(state=state)
    return ApplicationsListResponse(
        applications=[ApplicationAdminResponse.from_dto(item) for item in applications]
    )


@router.post("/applications/{application_id}/approve", response_model=ApplicationAdminResponse)
def approve_application(
    application_id: UUID,
    service: ApplicationsDependency,
) -> ApplicationAdminResponse:
    application = service.approve(application_id)
    return ApplicationAdminResponse.from_dto(application)


@router.post("/applications/{application_id}/reject", response_model=ApplicationAdminResponse)
def reject_application(
    application_id: UUID,
    body: RejectApplicationRequest,
    service: ApplicationsDependency,
) -> ApplicationAdminResponse:
    application = service.reject(application_id, reason=body.reason)
    return ApplicationAdminResponse.from_dto(application)


@router.get("/clients", response_model=ClientsListResponse)
def list_clients(
    service: ClientsDependency,
    state: ClientState | None = None,
) -> ClientsListResponse:
    clients = service.list_clients(state=state)
    return ClientsListResponse(clients=[ClientAdminResponse.from_dto(item) for item in clients])
