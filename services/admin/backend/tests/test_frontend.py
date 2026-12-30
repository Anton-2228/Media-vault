from pathlib import Path

from fastapi.testclient import TestClient
from pydantic import SecretStr

from admin.main import create_app
from admin.settings import Settings

TEST_SESSION_KEY = SecretStr("test-admin-session-signing-key-32b!")


def _make_static_dir(tmp_path: Path) -> Path:
    static = tmp_path / "dist"
    assets = static / "assets"
    assets.mkdir(parents=True)
    (static / "index.html").write_text("<!doctype html><div id='root'></div>", encoding="utf-8")
    (assets / "app-abc123.js").write_text("console.log('admin');", encoding="utf-8")
    return static


def test_frontend_serves_index_assets_and_spa_fallback(tmp_path: Path):
    static = _make_static_dir(tmp_path)
    app = create_app(Settings(session_key=TEST_SESSION_KEY, static_dir=static))

    with TestClient(app) as client:
        root = client.get("/")
        assert root.status_code == 200
        assert "<div id='root'></div>" in root.text
        assert root.headers["cache-control"] == "no-cache"

        spa_route = client.get("/applications/pending")
        assert spa_route.status_code == 200
        assert "<div id='root'></div>" in spa_route.text

        asset = client.get("/assets/app-abc123.js")
        assert asset.status_code == 200
        assert "console.log('admin');" in asset.text
        assert "immutable" in asset.headers["cache-control"]

        missing_asset = client.get("/assets/does-not-exist.js")
        assert missing_asset.status_code == 404
        assert missing_asset.json() == {"code": "not_found"}


def test_frontend_does_not_shadow_api_or_metrics_or_allow_traversal(tmp_path: Path):
    static = _make_static_dir(tmp_path)
    (tmp_path / "secret.txt").write_text("do-not-expose", encoding="utf-8")
    app = create_app(Settings(session_key=TEST_SESSION_KEY, static_dir=static))

    with TestClient(app) as client:
        assert client.get("/metrics").status_code == 200

        unknown_api = client.get("/api/no-such-endpoint")
        assert unknown_api.status_code == 404
        assert unknown_api.json() == {"code": "not_found"}

        protected_api = client.get("/api/auth/me")
        assert protected_api.status_code == 401
        assert protected_api.json() == {"code": "unauthorized"}

        traversal = client.get("/%2e%2e/secret.txt")
        assert traversal.status_code == 404
        assert "do-not-expose" not in traversal.text


def test_missing_static_dir_does_not_prevent_startup(tmp_path: Path):
    missing = tmp_path / "missing-dist"
    app = create_app(Settings(session_key=TEST_SESSION_KEY, static_dir=missing))

    with TestClient(app) as client:
        assert client.get("/metrics").status_code == 200
        assert client.get("/").status_code == 404
