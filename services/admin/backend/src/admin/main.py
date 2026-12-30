from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from admin.api.errors import register_error_handlers
from admin.api.routes import router as api_router
from admin.auth_client import AuthClient, HttpAuthClient
from admin.frontend import register_frontend
from admin.metrics import MetricsMiddleware, metrics
from admin.rate_limit import InMemoryLoginRateLimiter, LoginRateLimiter
from admin.sessions import HmacSessionManager, SessionManager
from admin.settings import Settings


def create_app(
    settings: Settings | None = None,
    *,
    auth_client: AuthClient | None = None,
    session_manager: SessionManager | None = None,
    rate_limiter: LoginRateLimiter | None = None,
) -> FastAPI:
    resolved_settings = settings or Settings()
    resolved_auth = auth_client or HttpAuthClient(
        resolved_settings.auth_url, timeout=resolved_settings.auth_timeout
    )
    resolved_sessions = session_manager or HmacSessionManager(
        resolved_settings.session_key.get_secret_value().encode("utf-8"),
        ttl_seconds=resolved_settings.session_ttl,
    )
    resolved_limiter = rate_limiter or InMemoryLoginRateLimiter(
        max_failures=resolved_settings.login_max_failures,
        window_seconds=resolved_settings.login_window_seconds,
        block_seconds=resolved_settings.login_block_seconds,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        resolved_auth.close()

    app = FastAPI(title="Media Vault: admin", lifespan=lifespan)
    app.state.settings = resolved_settings
    app.state.auth_client = resolved_auth
    app.state.session_manager = resolved_sessions
    app.state.rate_limiter = resolved_limiter
    app.add_middleware(MetricsMiddleware)
    app.include_router(api_router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_frontend(app, resolved_settings.static_dir)
    register_error_handlers(app)
    return app
