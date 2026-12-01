# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Unit tests for {prefix}-aware route construction.

These build a FastAPI app directly from the endpoint modules' build_router()
factories, with a stub backend and no real catalog data, so they exercise
only route shape and /v1/config overrides — not catalog behavior (covered by
test_api.py against the live server, whose config.yaml has no `prefix` set).
"""

from fastapi import FastAPI
from fastapi.testclient import TestClient

from icepeek.backend import CatalogBackend
from icepeek.endpoints import config as config_endpoints
from icepeek.endpoints import namespaces as namespaces_endpoints
from icepeek.endpoints import plan as plan_endpoints
from icepeek.endpoints import stubs as stubs_endpoints
from icepeek.endpoints import tables as tables_endpoints


class _EmptyBackend(CatalogBackend):
    async def get(self, name):
        return None

    async def list_names(self):
        return []

    async def start(self, config):
        pass

    async def stop(self):
        pass


def _build_app(prefix: str | None) -> FastAPI:
    prefix_path = f"/v1/{prefix}" if prefix else "/v1"
    app = FastAPI()
    app.state.backend = _EmptyBackend()
    app.include_router(config_endpoints.build_router(prefix))
    app.include_router(namespaces_endpoints.build_router(prefix_path))
    app.include_router(tables_endpoints.build_router(prefix_path))
    app.include_router(plan_endpoints.build_router(prefix_path))
    app.include_router(stubs_endpoints.build_router(prefix_path))
    return app


class TestNoPrefixConfigured:
    def test_bare_route_reachable(self):
        client = TestClient(_build_app(None))
        r = client.get("/v1/namespaces")
        assert r.status_code == 200
        assert r.json() == {"namespaces": []}

    def test_prefixed_route_404s(self):
        client = TestClient(_build_app(None))
        r = client.get("/v1/anything/namespaces")
        assert r.status_code == 404

    def test_config_has_no_prefix_override(self):
        client = TestClient(_build_app(None))
        body = client.get("/v1/config").json()
        assert body["overrides"] == {}


class TestPrefixConfigured:
    def test_prefixed_route_reachable(self):
        client = TestClient(_build_app("mywarehouse"))
        r = client.get("/v1/mywarehouse/namespaces")
        assert r.status_code == 200
        assert r.json() == {"namespaces": []}

    def test_bare_route_404s(self):
        client = TestClient(_build_app("mywarehouse"))
        r = client.get("/v1/namespaces")
        assert r.status_code == 404

    def test_config_has_prefix_override(self):
        client = TestClient(_build_app("mywarehouse"))
        body = client.get("/v1/config").json()
        assert body["overrides"] == {"prefix": "mywarehouse"}

    def test_stub_route_respects_prefix(self):
        client = TestClient(_build_app("mywarehouse"))
        r = client.post("/v1/mywarehouse/namespaces", json={})
        assert r.status_code == 501
        assert client.post("/v1/namespaces", json={}).status_code == 404

    def test_oauth_tokens_never_takes_prefix(self):
        client = TestClient(_build_app("mywarehouse"))
        assert client.post("/v1/oauth/tokens", json={}).status_code == 501
        assert client.post("/v1/mywarehouse/oauth/tokens", json={}).status_code == 404
