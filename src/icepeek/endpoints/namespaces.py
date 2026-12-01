# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from .errors import _iceberg_error, _decode_namespace


def build_router(prefix_path: str) -> APIRouter:
    router = APIRouter()

    @router.get(f"{prefix_path}/namespaces")
    async def list_namespaces(request: Request, parent: str | None = None):
        backend = request.app.state.backend

        if parent:
            parent_ns = _decode_namespace(parent)
            # Namespaces are flat — one level, one catalog — so no namespace has children.
            exists = len(parent_ns) == 1 and await backend.get(parent_ns[0]) is not None
            if not exists:
                return _iceberg_error(
                    f"Namespace does not exist: {'.'.join(parent_ns)}", "NoSuchNamespaceException", 404
                )
            return JSONResponse({"namespaces": []})

        names = await backend.list_names()
        return JSONResponse({"namespaces": [[name] for name in names]})

    @router.get(f"{prefix_path}/namespaces/{{namespace}}")
    async def get_namespace(request: Request, namespace: str):
        backend = request.app.state.backend
        ns = _decode_namespace(namespace)
        if len(ns) != 1 or await backend.get(ns[0]) is None:
            return _iceberg_error(
                f"Namespace does not exist: {'.'.join(ns)}", "NoSuchNamespaceException", 404
            )
        return JSONResponse({"namespace": list(ns), "properties": {}})

    return router
