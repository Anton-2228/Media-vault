from fastapi import FastAPI

from admin.api.errors import register_error_handlers
from admin.metrics import MetricsMiddleware, metrics
from admin.settings import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(title="Media Vault: admin")
    app.state.settings = settings or Settings()
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
