import logging
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request, Response, status

from admin.api.schemas import (
    ApplicationsResponse,
    ClientsResponse,
    LoginRequest,
    ReasonRequest,
    SessionResponse,
)
from admin.auth_client import (
    Application,
    ApplicationState,
    AuthClient,
    AuthInvalidCredentialsError,
    AuthUnavailableError,
    Client,
    ClientState,
    ReissuedSecret,
)
from admin.metrics import LOGIN_ATTEMPTS
from admin.rate_limit import LoginBlockedError, LoginRateLimiter
from admin.sessions import AdminSession, InvalidSessionError, SessionManager
from admin.settings import Settings

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api")


def _settings(request: Request) -> Settings:
    return request.app.state.settings


def _auth_client(request: Request) -> AuthClient:
    return request.app.state.auth_client


def _sessions(request: Request) -> SessionManager:
    return request.app.state.session_manager


def _rate_limiter(request: Request) -> LoginRateLimiter:
    return request.app.state.rate_limiter


def _current_admin(
    request: Request,
    settings: Annotated[Settings, Depends(_settings)],
    sessions: Annotated[SessionManager, Depends(_sessions)],
) -> AdminSession:
    token = request.cookies.get(settings.session_cookie_name)
    if not token:
        raise InvalidSessionError()
    return sessions.verify(token)


def _client_address(request: Request, settings: Settings) -> str:
    if settings.trust_proxy_headers:
        first = request.headers.get("x-forwarded-for", "").split(",", 1)[0].strip()
        if first:
            return first
    return request.client.host if request.client is not None else "unknown"


def _cookie_attrs(settings: Settings) -> dict[str, Any]:
    return {
        "key": settings.session_cookie_name,
        "path": "/",
        "httponly": True,
        "samesite": "lax",
        "secure": settings.session_cookie_secure,
    }


SettingsDep = Annotated[Settings, Depends(_settings)]
AuthClientDep = Annotated[AuthClient, Depends(_auth_client)]
SessionsDep = Annotated[SessionManager, Depends(_sessions)]
RateLimiterDep = Annotated[LoginRateLimiter, Depends(_rate_limiter)]
CurrentAdminDep = Annotated[AdminSession, Depends(_current_admin)]


@router.post("/auth/login", response_model=SessionResponse)
def login(
    body: LoginRequest,
    request: Request,
    response: Response,
    settings: SettingsDep,
    auth_client: AuthClientDep,
    sessions: SessionsDep,
    rate_limiter: RateLimiterDep,
) -> SessionResponse:
    address = _client_address(request, settings)
    try:
        rate_limiter.check(address)
    except LoginBlockedError as error:
        LOGIN_ATTEMPTS.labels("blocked").inc()
        logger.warning(
            "admin login blocked", extra={"address": address, "retry_after": error.retry_after}
        )
        raise

    try:
        identity = auth_client.login(username=body.username, password=body.password)
    except AuthInvalidCredentialsError:
        try:
            rate_limiter.record_failure(address)
        except LoginBlockedError as error:
            LOGIN_ATTEMPTS.labels("blocked").inc()
            logger.warning(
                "admin address blocked after failed logins",
                extra={"address": address, "retry_after": error.retry_after},
            )
            raise
        LOGIN_ATTEMPTS.labels("invalid_credentials").inc()
        logger.warning(
            "admin login failed", extra={"address": address, "reason": "invalid_credentials"}
        )
        raise
    except AuthUnavailableError:
        LOGIN_ATTEMPTS.labels("auth_unavailable").inc()
        raise

    rate_limiter.record_success(address)
    cookie_value, session = sessions.create(identity)
    response.set_cookie(value=cookie_value, max_age=settings.session_ttl, **_cookie_attrs(settings))
    response.headers["Cache-Control"] = "no-store"
    LOGIN_ATTEMPTS.labels("success").inc()
    logger.info("admin logged in", extra={"admin_id": session.admin_id, "address": address})
    return SessionResponse.from_session(session)


@router.post("/auth/logout", status_code=status.HTTP_204_NO_CONTENT)
def logout(
    request: Request, response: Response, settings: SettingsDep, sessions: SessionsDep
) -> None:
    if token := request.cookies.get(settings.session_cookie_name):
        sessions.revoke(token)
    response.delete_cookie(**_cookie_attrs(settings))


@router.get("/auth/me", response_model=SessionResponse)
def current_session(response: Response, admin: CurrentAdminDep) -> SessionResponse:
    response.headers["Cache-Control"] = "no-store"
    return SessionResponse.from_session(admin)


@router.get("/applications", response_model=ApplicationsResponse)
def list_applications(
    admin: CurrentAdminDep, auth_client: AuthClientDep, state: ApplicationState | None = None
) -> ApplicationsResponse:
    return ApplicationsResponse(applications=auth_client.list_applications(state=state))


@router.post("/applications/{application_id}/approve", response_model=Application)
def approve_application(
    application_id: UUID, admin: CurrentAdminDep, auth_client: AuthClientDep
) -> Application:
    result = auth_client.approve_application(application_id)
    logger.info(
        "application approved", extra={"application_id": application_id, "admin_id": admin.admin_id}
    )
    return result


@router.post("/applications/{application_id}/reject", response_model=Application)
def reject_application(
    application_id: UUID, body: ReasonRequest, admin: CurrentAdminDep, auth_client: AuthClientDep
) -> Application:
    result = auth_client.reject_application(application_id, reason=body.reason)
    logger.info(
        "application rejected", extra={"application_id": application_id, "admin_id": admin.admin_id}
    )
    return result


@router.get("/clients", response_model=ClientsResponse)
def list_clients(
    admin: CurrentAdminDep, auth_client: AuthClientDep, state: ClientState | None = None
) -> ClientsResponse:
    return ClientsResponse(clients=auth_client.list_clients(state=state))


@router.post("/clients/{client_id}/block", response_model=Client)
def block_client(client_id: UUID, admin: CurrentAdminDep, auth_client: AuthClientDep) -> Client:
    result = auth_client.block_client(client_id)
    logger.info("client blocked", extra={"client_id": client_id, "admin_id": admin.admin_id})
    return result


@router.post("/clients/{client_id}/unblock", response_model=Client)
def unblock_client(client_id: UUID, admin: CurrentAdminDep, auth_client: AuthClientDep) -> Client:
    result = auth_client.unblock_client(client_id)
    logger.info("client unblocked", extra={"client_id": client_id, "admin_id": admin.admin_id})
    return result


@router.post("/clients/{client_id}/revoke", response_model=Client)
def revoke_client(
    client_id: UUID, body: ReasonRequest, admin: CurrentAdminDep, auth_client: AuthClientDep
) -> Client:
    result = auth_client.revoke_client(client_id, reason=body.reason)
    logger.info("client revoked", extra={"client_id": client_id, "admin_id": admin.admin_id})
    return result


@router.post("/clients/{client_id}/reissue-secret", response_model=ReissuedSecret)
def reissue_client_secret(
    client_id: UUID, response: Response, admin: CurrentAdminDep, auth_client: AuthClientDep
) -> ReissuedSecret:
    # Новый секрет возвращается ровно один раз: не кэшируется, не сохраняется и не пишется в лог.
    result = auth_client.reissue_client_secret(client_id)
    response.headers["Cache-Control"] = "no-store"
    logger.info(
        "client secret reissued", extra={"client_id": client_id, "admin_id": admin.admin_id}
    )
    return result
