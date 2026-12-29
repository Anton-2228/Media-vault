"""Внешние эндпоинты управления собственной регистрацией сервиса-пользователя."""

from typing import Annotated

from fastapi import APIRouter, Header

from auth.api.dependencies import ClientsDependency, TokensDependency
from auth.api.schemas import SelfRevokeResponse
from auth.database.errors import ClientNotFoundError, ClientStateConflictError
from auth.tokens import TokenRejectedError

router = APIRouter(prefix="/clients")


@router.post("/me/revoke", response_model=SelfRevokeResponse)
def revoke_self(
    tokens: TokensDependency,
    clients: ClientsDependency,
    authorization: Annotated[str | None, Header()] = None,
) -> SelfRevokeResponse:
    verified = tokens.verify_bearer_header(authorization)
    try:
        revoked = clients.revoke_by_self(verified.client_id)
    except (ClientNotFoundError, ClientStateConflictError) as error:
        # За время между проверкой токена и отзывом клиента заблокировали или уже отозвали.
        raise TokenRejectedError("token_invalid") from error
    return SelfRevokeResponse(client_id=revoked.id, name=revoked.name, state=revoked.state)
