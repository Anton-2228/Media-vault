from uuid import UUID

from fastapi import APIRouter, status

from auth.api.dependencies import ApplicationsDependency
from auth.api.schemas import (
    ApplicationCreatedResponse,
    ApplicationStatusResponse,
    SubmitApplicationRequest,
)

router = APIRouter(prefix="/applications")


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=ApplicationCreatedResponse,
)
def submit_application(
    body: SubmitApplicationRequest,
    service: ApplicationsDependency,
) -> ApplicationCreatedResponse:
    application = service.submit(name=body.name, description=body.description)
    return ApplicationCreatedResponse(
        application_id=application.id,
        name=application.name,
        state=application.state,
        created_at=application.created_at,
    )


@router.get(
    "/{application_id}",
    response_model=ApplicationStatusResponse,
    response_model_exclude_none=True,
)
def get_application_status(
    application_id: UUID,
    service: ApplicationsDependency,
) -> ApplicationStatusResponse:
    result = service.get_status(application_id)
    return ApplicationStatusResponse(
        application_id=result.application.id,
        name=result.application.name,
        state=result.application.state,
        rejection_reason=result.application.rejection_reason,
        client_id=result.client_id,
        secret=result.secret,
    )
