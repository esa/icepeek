# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Regression tests for review item #4: malformed JSON in the plan endpoint
must produce a 400 BadRequestException in the standard Iceberg error
envelope, not an unhandled json.JSONDecodeError (500).

Also covers valid-but-non-dict bodies (list, string, number): before the
fix these crashed on body.get("filter") with AttributeError, also a 500.
"""

from fastapi import FastAPI
from fastapi.testclient import TestClient

from icepeek.backend import CatalogBackend, CatalogHandle
from icepeek.endpoints import plan as plan_endpoints


class _PlanStubHandle(CatalogHandle):
    """Handle that reports one table and returns one canned plan row, so
    the endpoint reaches the body-parsing code under test."""

    async def list_tables(self) -> list[str]:
        return ["t"]

    async def table_metadata(self, table: str) -> dict | None:
        return None

    async def has_table(self, table: str) -> bool:
        return table == "t"

    async def plan(self, table: str, filter_expr) -> list[str]:
        return ['{"file-path": "file-0.parquet"}']


class _StubBackend(CatalogBackend):
    async def get(self, name):
        return _PlanStubHandle()

    async def list_names(self) -> list[str]:
        return ["c"]

    async def start(self, config):
        pass

    async def stop(self):
        pass


def _build_app() -> FastAPI:
    app = FastAPI()
    app.state.backend = _StubBackend()
    app.include_router(plan_endpoints.build_router("/v1"))
    return app


def test_malformed_json_returns_400():
    client = TestClient(_build_app())
    r = client.post(
        "/v1/namespaces/c/tables/t/plan",
        content=b"{not json",
        headers={"Content-Type": "application/json"},
    )
    assert r.status_code == 400
    err = r.json()["error"]
    assert err["type"] == "BadRequestException"
    assert err["code"] == 400
    assert "Malformed JSON" in err["message"]


def test_non_utf8_body_returns_400():
    """request.json() decodes the bytes before parsing, so invalid UTF-8
    raises UnicodeDecodeError, not JSONDecodeError — both are ValueError
    subclasses, which is what the endpoint catches. Otherwise this would
    be a 500."""
    client = TestClient(_build_app())
    r = client.post(
        "/v1/namespaces/c/tables/t/plan",
        content=b'{"a": "\xe9"}',
        headers={"Content-Type": "application/json"},
    )
    assert r.status_code == 400
    err = r.json()["error"]
    assert err["type"] == "BadRequestException"
    assert err["code"] == 400


def test_non_dict_json_body_returns_400():
    client = TestClient(_build_app())
    for body in ('[1, 2]', '"a string"', '42'):
        r = client.post(
            "/v1/namespaces/c/tables/t/plan",
            content=body.encode(),
            headers={"Content-Type": "application/json"},
        )
        assert r.status_code == 400, body
        err = r.json()["error"]
        assert err["type"] == "BadRequestException"
        assert err["code"] == 400


def test_valid_plan_body_still_works():
    """The happy path is unchanged: a dict body (even without a filter
    key) plans normally."""
    client = TestClient(_build_app())
    r = client.post("/v1/namespaces/c/tables/t/plan", json={})
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "completed"
    assert len(body["file-scan-tasks"]) == 1
