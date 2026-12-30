from fastapi import FastAPI

from subscriptions.api.errors import register_error_handlers
from subscriptions.metrics import MetricsMiddleware, metrics
from subscriptions.settings import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    """Собирает приложение FastAPI сервиса подписок."""
    app = FastAPI(title="Media Vault: subscriptions")
    app.state.settings = settings or Settings()
    app.add_middleware(MetricsMiddleware)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    register_error_handlers(app)
    return app
