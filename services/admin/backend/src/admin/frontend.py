"""Раздача собранного React-приложения (SPA) как статики."""

import logging
from pathlib import Path

from fastapi import FastAPI, Response, status
from fastapi.responses import FileResponse, JSONResponse

logger = logging.getLogger(__name__)


def register_frontend(app: FastAPI, static_dir: Path | None) -> None:
    """Подключает раздачу статики и SPA-фоллбэк, если задана директория с index.html."""
    if static_dir is None:
        return

    root = static_dir.resolve()
    index_file = root / "index.html"
    if not index_file.is_file():
        logger.warning(
            "frontend static directory does not contain index.html",
            extra={"static_dir": str(root)},
        )
        return

    def _serve_index() -> FileResponse:
        return FileResponse(index_file, headers={"Cache-Control": "no-cache"})

    @app.get("/", include_in_schema=False)
    def frontend_index() -> Response:
        return _serve_index()

    @app.get("/{full_path:path}", include_in_schema=False)
    def frontend_asset_or_spa(full_path: str) -> Response:
        # Неизвестные маршруты API не должны подменяться HTML-страницей SPA.
        if full_path == "api" or full_path.startswith("api/"):
            return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

        candidate = (root / full_path).resolve()
        if not candidate.is_relative_to(root):
            return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)

        if candidate.is_file():
            headers = (
                {"Cache-Control": "public, max-age=31536000, immutable"}
                if full_path.startswith("assets/")
                else None
            )
            return FileResponse(candidate, headers=headers)

        if full_path.startswith("assets/"):
            return JSONResponse({"code": "not_found"}, status.HTTP_404_NOT_FOUND)
        return _serve_index()
