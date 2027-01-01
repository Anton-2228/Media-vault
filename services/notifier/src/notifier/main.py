from fastapi import FastAPI

from notifier.api.errors import register_error_handlers
from notifier.metrics import MetricsMiddleware, metrics
from notifier.settings import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    """Собирает асинхронное приложение FastAPI сервиса-нотифайера."""
    app = FastAPI(title="Media Vault: notifier")
    app.state.settings = settings or Settings()
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
