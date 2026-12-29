import json
from datetime import UTC, datetime
from uuid import uuid4

import httpx2 as httpx
import pytest

from admin.auth_client import (
    ApplicationState,
    AuthInvalidCredentialsError,
    AuthNotFoundError,
    AuthStateConflictError,
    AuthUnavailableError,
    AuthValidationError,
    ClientState,
    HttpAuthClient,
)


def _make_client(handler) -> HttpAuthClient:
    transport = httpx.MockTransport(handler)
    return HttpAuthClient(
        "http://auth.test",
        http_client=httpx.Client(base_url="http://auth.test", transport=transport),
    )


def _app_payload(app_id=None, *, state="pending", extra=None) -> dict:
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC).isoformat()
    data = {
        "application_id": str(app_id or uuid4()),
        "name": "telegram-collector",
        "description": "Собирает медиа",
        "state": state,
        "rejection_reason": None,
        "created_at": now,
        "updated_at": now,
    }
    if extra:
        data.update(extra)
    return data


def _client_payload(client_id=None, *, state="active", extra=None) -> dict:
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC).isoformat()
    data = {
        "client_id": str(client_id or uuid4()),
        "name": "telegram-collector",
        "description": "Собирает медиа",
        "state": state,
        "revocation_reason": None,
        "created_at": now,
        "updated_at": now,
    }
    if extra:
        data.update(extra)
    return data


def test_login_and_unknown_fields_are_ignored():
    admin_id = uuid4()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/admin/login"
        assert json.loads(request.content) == {"username": "admin", "password": "secret"}
        return httpx.Response(
            200, json={"admin_id": str(admin_id), "username": "admin", "future_field": 123}
        )

    client = _make_client(handler)
    identity = client.login(username="admin", password="secret")

    assert identity.admin_id == admin_id
    assert identity.username == "admin"


def test_applications_endpoints_and_query_params():
    app_id = uuid4()
    seen: list[tuple[str, str, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path, dict(request.url.params)))
        if request.url.path == "/admin/applications":
            return httpx.Response(
                200,
                json={"applications": [_app_payload(app_id, extra={"new_field": "ignored"})]},
            )
        if request.url.path.endswith("/approve"):
            return httpx.Response(200, json=_app_payload(app_id, state="approved"))
        if request.url.path.endswith("/reject"):
            assert json.loads(request.content) == {"reason": "дубликат"}
            return httpx.Response(
                200,
                json=_app_payload(app_id, state="rejected", extra={"rejection_reason": "дубликат"}),
            )
        raise AssertionError(f"unexpected path {request.url.path}")

    client = _make_client(handler)
    apps = client.list_applications(state=ApplicationState.PENDING)
    approved = client.approve_application(app_id)
    rejected = client.reject_application(app_id, reason="дубликат")

    assert len(apps) == 1 and apps[0].application_id == app_id
    assert approved.state == "approved"
    assert rejected.rejection_reason == "дубликат"
    assert seen[0] == ("GET", "/admin/applications", {"state": "pending"})


def test_clients_endpoints_and_reissue_secret_hidden_from_repr():
    client_id = uuid4()
    reissued_secret = "very-sensitive-reissued-secret-value"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/admin/clients":
            assert dict(request.url.params) == {"state": "active"}
            return httpx.Response(200, json={"clients": [_client_payload(client_id)]})
        if request.url.path.endswith("/block"):
            return httpx.Response(200, json=_client_payload(client_id, state="blocked"))
        if request.url.path.endswith("/unblock"):
            return httpx.Response(200, json=_client_payload(client_id, state="active"))
        if request.url.path.endswith("/revoke"):
            assert json.loads(request.content) == {"reason": "скомпрометирован"}
            return httpx.Response(
                200,
                json=_client_payload(
                    client_id, state="revoked", extra={"revocation_reason": "скомпрометирован"}
                ),
            )
        if request.url.path.endswith("/reissue-secret"):
            return httpx.Response(
                200,
                json={
                    "client_id": str(client_id),
                    "name": "telegram-collector",
                    "state": "active",
                    "secret": reissued_secret,
                },
            )
        raise AssertionError(f"unexpected path {request.url.path}")

    client = _make_client(handler)
    listed = client.list_clients(state=ClientState.ACTIVE)
    blocked = client.block_client(client_id)
    unblocked = client.unblock_client(client_id)
    revoked = client.revoke_client(client_id, reason="скомпрометирован")
    reissued = client.reissue_client_secret(client_id)

    assert len(listed) == 1 and listed[0].client_id == client_id
    assert blocked.state == "blocked"
    assert unblocked.state == "active"
    assert revoked.revocation_reason == "скомпрометирован"
    assert reissued.secret == reissued_secret
    assert reissued_secret not in repr(reissued)


def test_error_status_mapping():
    with pytest.raises(AuthInvalidCredentialsError):
        _make_client(lambda _: httpx.Response(401, json={"code": "invalid_credentials"})).login(
            username="admin", password="bad"
        )

    with pytest.raises(AuthNotFoundError):
        _make_client(lambda _: httpx.Response(404, json={"code": "not_found"})).block_client(
            uuid4()
        )

    with pytest.raises(AuthStateConflictError) as conflict_exc:
        _make_client(
            lambda _: httpx.Response(409, json={"code": "invalid_state", "state": "revoked"})
        ).block_client(uuid4())
    assert conflict_exc.value.actual_state == "revoked"

    with pytest.raises(AuthValidationError) as val_exc:
        _make_client(
            lambda _: httpx.Response(
                422,
                json={
                    "detail": [
                        {
                            "type": "value_error",
                            "loc": ["body", "reason"],
                            "msg": "empty",
                            "input": "secret",
                        }
                    ]
                },
            )
        ).reject_application(uuid4(), reason=" ")
    assert val_exc.value.detail == [
        {"type": "value_error", "loc": ["body", "reason"], "msg": "empty"}
    ]

    with pytest.raises(AuthUnavailableError):
        _make_client(
            lambda _: httpx.Response(503, json={"code": "database_unavailable"})
        ).list_clients()


def test_network_error_and_malformed_response_do_not_leak_secret():
    def raise_network(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    with pytest.raises(AuthUnavailableError):
        _make_client(raise_network).list_clients()

    leaked_secret = "do-not-leak-in-schema-error"
    with pytest.raises(AuthUnavailableError) as schema_exc:
        _make_client(
            lambda _: httpx.Response(200, json={"client_id": "not-a-uuid", "secret": leaked_secret})
        ).reissue_client_secret(uuid4())
    assert leaked_secret not in str(schema_exc.value)
