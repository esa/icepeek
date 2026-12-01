# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

from fastapi import APIRouter
from fastapi.responses import JSONResponse

IMPLEMENTED_ENDPOINTS = [
    "GET /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "GET /v1/{prefix}/namespaces/{namespace}/views",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
]
# Kept as literal "{prefix}" templates regardless of whether a prefix is
# actually configured: PyIceberg's own Capability table hardcodes these
# exact strings and matches the server's advertised endpoints literally
# (see pyiceberg.catalog.rest.Capability / API_PREFIX), not by substituting
# the real prefix value. This is a capability descriptor, not a URL to build.


def build_router(prefix: str | None) -> APIRouter:
    router = APIRouter()

    @router.get("/v1/config")
    async def get_config():
        # If a server-wide prefix is configured, force it via `overrides` so
        # compliant clients (e.g. PyIceberg) include it in every subsequent
        # URL automatically — see GET /v1/{prefix}/namespaces/... below.
        overrides = {"prefix": prefix} if prefix else {}
        return JSONResponse({
            "defaults": {},
            "overrides": overrides,
            "endpoints": IMPLEMENTED_ENDPOINTS,
        })

    return router
