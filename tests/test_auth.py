"""Who may explain an AP and read a task (#36), and the error format of the answers (#37)."""
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient
from jose import JWTError

from ap_explanation.api.middlewares import auth
from ap_explanation.api.v1.provenance.managed import managed
from ap_explanation.di import (
    get_authentication_service,
    get_authorization_service,
    get_moma_client,
)
from ap_explanation.main import app
from ap_explanation.services.authorization import DatasetRole
from ap_explanation.services.moma import MomaFailedError, MomaUnreachableError

AP = json.loads((Path(__file__).parent.parent / "fixtures" / "explain_sql_query_mathe.json").read_text())
DB_NODE = next(n["id"] for n in AP["nodes"] if "RelationalDatabase" in n["labels"])

# token -> realm roles
TOKENS = {
    "admin": ["dg_admin"],
    "system": ["dg_system"],
    "curator": ["dg_dataset-curator"],
    "alice": ["dg_user"],
    "bob": ["dg_user"],
    "norole": ["offline_access"],
}


class FakeAuthentication:
    def validate(self, token: str) -> dict[str, Any]:
        if token not in TOKENS:
            raise JWTError("bad token")
        return {"sub": token, "azp": "swagger", "realm_access": {"roles": TOKENS[token]}}


class FakeGateway:
    """alice holds download on ds-1 only."""

    async def has_dataset_grant(self, token: str, what: DatasetRole, dataset_id: str) -> bool:
        return token == "alice" and what == DatasetRole.DOWNLOAD and dataset_id == "ds-1"


class FakeMoma:
    def __init__(self) -> None:
        self.datasets: dict[str, list[str]] = {DB_NODE: ["ds-1"]}
        self.error: Exception | None = None
        self.calls: list[str] = []

    async def dataset_ids_of(self, node_id: str) -> list[str]:
        self.calls.append(node_id)
        if self.error:
            raise self.error
        return self.datasets.get(node_id, [])


class FakeCache(dict[str, Any]):
    def set(self, key: str, value: Any, ttl: int = 0) -> None:
        self[key] = value


@pytest.fixture
def moma():
    return FakeMoma()


@pytest.fixture
def client(moma: FakeMoma, monkeypatch: pytest.MonkeyPatch):
    cache = FakeCache()
    monkeypatch.setattr(auth, "get_cache_provider", lambda: cache)
    ids = iter(f"task-{i}" for i in range(100))
    dispatched: list[Any] = []

    def delay(*args: Any, **kwargs: Any):
        dispatched.append(args)
        return SimpleNamespace(id=next(ids))
    monkeypatch.setattr(managed.explain_task, "delay", delay)
    monkeypatch.setattr("ap_explanation.api.v1.provenance.managed.task_status.celery_app.AsyncResult",
                        lambda task_id: SimpleNamespace(status="PENDING"))

    app.dependency_overrides = {
        get_authentication_service: FakeAuthentication,
        get_authorization_service: FakeGateway,
        get_moma_client: lambda: moma,
    }
    c = TestClient(app, raise_server_exceptions=False)
    c.dispatched = dispatched  # type: ignore[attr-defined]
    yield c
    app.dependency_overrides = {}


def explain(client: TestClient, token: str | None):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return client.post("/api/v1/aps/explanation", json=AP, headers=headers)


def as_(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def assert_error(resp: Any, status: int, code: str) -> dict[str, Any]:
    assert resp.status_code == status, resp.text
    body = resp.json()
    assert body["source"] == "ap-explanation"
    assert body["code"] == code
    assert body["visibility"] in ("user", "system")
    assert body["message"] and body["detail"]
    assert body["correlationId"] == resp.headers["x-tracking-correlation"]
    return body


# --- explain -------------------------------------------------------------

def test_no_token_is_401(client: TestClient):
    assert_error(explain(client, None), 401, "UNAUTHENTICATED")
    assert_error(explain(client, "forged"), 401, "INVALID_TOKEN")
    assert client.dispatched == []  # type: ignore[attr-defined]


def test_token_without_datagems_role_is_403(client: TestClient):
    assert_error(explain(client, "norole"), 403, "NO_PLATFORM_ROLE")


@pytest.mark.parametrize("token", ["admin", "system", "curator"])
def test_privileged_callers_skip_the_lookup(client: TestClient, moma: FakeMoma, token: str):
    assert explain(client, token).status_code == 202
    assert moma.calls == []


def test_user_with_download_grant_may_explain(client: TestClient, moma: FakeMoma):
    assert explain(client, "alice").status_code == 202
    assert moma.calls == [DB_NODE]


def test_user_without_grant_is_403_and_nothing_runs(client: TestClient):
    assert_error(explain(client, "bob"), 403, "FORBIDDEN")
    assert client.dispatched == []  # type: ignore[attr-defined]


def test_node_unknown_to_moma_is_for_privileged_callers_only(client: TestClient, moma: FakeMoma):
    moma.datasets = {}
    assert_error(explain(client, "alice"), 403, "FORBIDDEN")
    assert explain(client, "system").status_code == 202


def test_moma_error_is_forwarded_as_424(client: TestClient, moma: FakeMoma):
    upstream = {"source": "moma-management", "code": "INTERNAL_ERROR",
                "visibility": "system", "message": "boom"}
    moma.error = MomaFailedError("moma-management", 500, json.dumps(upstream))
    body = assert_error(explain(client, "alice"), 424, "DATASET_LOOKUP_FAILED")
    assert body["causes"] == [{"statusCode": 500, **upstream}]


def test_moma_unreachable_is_502(client: TestClient, moma: FakeMoma):
    moma.error = MomaUnreachableError("moma-management")
    assert_error(explain(client, "alice"), 502, "DATASET_LOOKUP_UNAVAILABLE")


def test_without_moma_only_privileged_callers_explain(client: TestClient):
    app.dependency_overrides[get_moma_client] = lambda: None
    assert_error(explain(client, "alice"), 403, "FORBIDDEN")
    assert explain(client, "admin").status_code == 202


def test_semiring_route_is_checked_too(client: TestClient):
    resp = client.post("/api/v1/aps/explanation/formula", json=AP, headers=as_("bob"))
    assert_error(resp, 403, "FORBIDDEN")


# --- task results ----------------------------------------------------------

def test_only_the_submitter_reads_a_task(client: TestClient):
    task_id = explain(client, "alice").json()["task_id"]
    assert client.get(f"/api/v1/aps/explanation/{task_id}", headers=as_("alice")).status_code == 200
    assert_error(client.get(f"/api/v1/aps/explanation/{task_id}", headers=as_("bob")),
                 404, "TASK_NOT_FOUND")
    assert client.get(f"/api/v1/aps/explanation/{task_id}", headers=as_("admin")).status_code == 200


def test_unknown_task_is_404_for_users(client: TestClient):
    assert_error(client.get("/api/v1/aps/explanation/nope", headers=as_("alice")),
                 404, "TASK_NOT_FOUND")


# --- error format ----------------------------------------------------------

def test_unknown_route(client: TestClient):
    assert_error(client.get("/api/v1/nope"), 404, "ROUTE_NOT_FOUND")


def test_invalid_body(client: TestClient):
    body = assert_error(client.post("/api/v1/aps/explanation", json={"nodes": []},
                                    headers=as_("admin")), 422, "VALIDATION_ERROR")
    assert body["context"]["errors"]


def test_unhandled_error_hides_its_text(client: TestClient, monkeypatch: pytest.MonkeyPatch):
    def boom(*args: Any, **kwargs: Any):
        raise RuntimeError("postgres://secret@internal-host")
    monkeypatch.setattr(managed.explain_task, "delay", boom)
    resp = explain(client, "admin")
    assert_error(resp, 500, "INTERNAL_ERROR")
    assert "secret" not in resp.text


def test_health_reports_the_version(client: TestClient):
    assert client.get("/api/v1/health").json() == {"status": "ok", "version": "dev"}


# --- MoMa client, against a real HTTP server --------------------------------

@pytest.mark.asyncio
async def test_moma_client_reads_dataset_ids_and_reuses_its_token():
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    from ap_explanation.services.moma import MomaClient

    seen: dict[str, Any] = {"tokens": 0}

    async def token(request: web.Request) -> web.Response:
        form = await request.post()
        assert form["grant_type"] == "client_credentials" and form["client_secret"] == "s3cret"
        seen["tokens"] += 1
        return web.json_response({"access_token": "svc-token", "expires_in": 300})

    async def datasets(request: web.Request) -> web.Response:
        assert request.headers["Authorization"] == "Bearer svc-token"
        seen["query"] = dict(request.query)
        # The shape of MoMa's GET /api/v1/datasets/
        return web.json_response({"datasets": [{"nodes": [
            {"id": "ds-1", "labels": ["sc:Dataset"], "properties": {}},
            {"id": "db-node", "labels": ["RelationalDatabase"], "properties": {}},
        ], "edges": []}], "page": 1, "pageSize": 100, "total": 1})

    app_ = web.Application()
    app_.router.add_post("/realms/dev/protocol/openid-connect/token", token)
    app_.router.add_get("/api/v1/datasets/", datasets)
    async with TestServer(app_) as server:
        base = str(server.make_url("")).rstrip("/")
        client = MomaClient(base, f"{base}/realms/dev/", "ap-explanation", "s3cret")
        assert await client.dataset_ids_of("db-node") == ["ds-1"]
        assert await client.dataset_ids_of("db-node") == ["ds-1"]
    assert seen["tokens"] == 1
    assert seen["query"]["nodeIds"] == "db-node"


@pytest.mark.asyncio
async def test_moma_client_reports_an_error_status():
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    from ap_explanation.services.moma import MomaClient

    async def token(request: web.Request) -> web.Response:
        return web.json_response({"error": "unauthorized_client"}, status=401)

    app_ = web.Application()
    app_.router.add_post("/protocol/openid-connect/token", token)
    async with TestServer(app_) as server:
        base = str(server.make_url("")).rstrip("/")
        with pytest.raises(MomaFailedError) as exc:
            await MomaClient(base, base, "ap-explanation", "wrong").dataset_ids_of("x")
    assert (exc.value.source, exc.value.status_code) == ("keycloak", 401)
