from fastapi import FastAPI

from auth.api.errors import register_error_handlers
from auth.metrics import MetricsMiddleware, metrics
from auth.settings import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(title="Media Vault: auth")
    app.state.settings = settings or Settings()
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
