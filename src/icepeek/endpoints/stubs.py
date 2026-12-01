# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

_NOT_IMPLEMENTED = JSONResponse(
    status_code=501,
    content={"error": {"message": "Not implemented", "type": "NotImplementedException", "code": 501}},
)


async def _stub(request: Request):
    return _NOT_IMPLEMENTED


# All non-GET paths from the spec, relative to prefix_path (which already
# includes /v1 and the optional configured {prefix} segment).
_STUB_ROUTES = [
    ("POST", "/namespaces"),
    ("DELETE", "/namespaces/{namespace}"),
    ("POST", "/namespaces/{namespace}/properties"),
    ("POST", "/namespaces/{namespace}/tables"),
    ("POST", "/namespaces/{namespace}/register"),
    ("POST", "/namespaces/{namespace}/tables/{table}"),
    ("DELETE", "/namespaces/{namespace}/tables/{table}"),
    ("POST", "/namespaces/{namespace}/tables/{table}/unregister"),
    ("GET", "/namespaces/{namespace}/tables/{table}/credentials"),
    ("POST", "/namespaces/{namespace}/tables/{table}/sign"),
    ("POST", "/namespaces/{namespace}/tables/{table}/metrics"),
    ("DELETE", "/namespaces/{namespace}/tables/{table}/plan/{plan_id}"),
    ("POST", "/namespaces/{namespace}/tables/{table}/tasks"),
    ("POST", "/tables/rename"),
    ("POST", "/transactions/commit"),
    ("GET", "/namespaces/{namespace}/functions"),
    ("GET", "/namespaces/{namespace}/functions/{function}"),
    ("POST", "/namespaces/{namespace}/views"),
    ("POST", "/namespaces/{namespace}/views/{view}"),
    ("DELETE", "/namespaces/{namespace}/views/{view}"),
    ("GET", "/namespaces/{namespace}/views/{view}"),
    ("POST", "/views/rename"),
    ("POST", "/namespaces/{namespace}/register-view"),
]


def build_router(prefix_path: str) -> APIRouter:
    """prefix_path already includes /v1 and the optional {prefix} segment.
    /v1/oauth/tokens is the one spec path that never takes {prefix}, so it's
    registered separately, unprefixed."""
    router = APIRouter()
    router.add_api_route("/v1/oauth/tokens", _stub, methods=["POST"])
    for method, path in _STUB_ROUTES:
        router.add_api_route(f"{prefix_path}{path}", _stub, methods=[method])
    return router
