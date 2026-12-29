"""Выдача bearer-token-ов и их проверка для gateway (ext_authz)."""

from typing import Annotated
from urllib.parse import quote

from fastapi import APIRouter, Header, Response, status

from auth.api.dependencies import TokensDependency
from auth.api.schemas import IssueTokenRequest, IssueTokenResponse

router = APIRouter()
_EXT_AUTHZ_METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]


@router.post("/tokens", response_model=IssueTokenResponse)
def issue_token(body: IssueTokenRequest, service: TokensDependency) -> IssueTokenResponse:
    issued = service.issue_token(client_id=body.client_id, secret=body.secret)
    return IssueTokenResponse(access_token=issued.access_token, expires_at=issued.expires_at)


@router.api_route("/ext-authz/bearer", methods=_EXT_AUTHZ_METHODS, include_in_schema=False)
@router.api_route(
    "/ext-authz/bearer/{path:path}", methods=_EXT_AUTHZ_METHODS, include_in_schema=False
)
def verify_bearer(
    service: TokensDependency,
    authorization: Annotated[str | None, Header()] = None,
    path: str = "",
) -> Response:
    verified = service.verify_bearer_header(authorization)
    # Имена заголовков заданы в README.md сервиса access (раздел «Заголовки сервиса-пользователя»).
    return Response(
        status_code=status.HTTP_200_OK,
        headers={
            "X-Client-Id": str(verified.client_id),
            # Название в percent-кодировке UTF-8: значение заголовка HTTP должно быть ASCII.
            "X-Client-Name": quote(verified.client_name, safe=""),
            "X-Client-Token-Expires-At": verified.expires_at.isoformat().replace("+00:00", "Z"),
        },
    )
