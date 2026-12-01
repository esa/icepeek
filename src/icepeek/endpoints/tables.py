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

    @router.get(f"{prefix_path}/namespaces/{{namespace}}/tables")
    async def list_tables(request: Request, namespace: str):
        backend = request.app.state.backend
        ns = _decode_namespace(namespace)
        if len(ns) != 1:
            return _iceberg_error(
                f"Namespace does not exist: {'.'.join(ns)}", "NoSuchNamespaceException", 404
            )
        handle = await backend.get(ns[0])
        if handle is None:
            return _iceberg_error(
                f"Namespace does not exist: {'.'.join(ns)}", "NoSuchNamespaceException", 404
            )

        names = await handle.list_tables()
        identifiers = [{"namespace": list(ns), "name": name} for name in names]
        return JSONResponse({"identifiers": identifiers})

    @router.get(f"{prefix_path}/namespaces/{{namespace}}/tables/{{table}}")
    async def load_table(request: Request, namespace: str, table: str):
        backend = request.app.state.backend
        ns = _decode_namespace(namespace)
        handle = await backend.get(ns[0]) if len(ns) == 1 else None
        if handle is None:
            return _iceberg_error(
                f"Table does not exist: {'.'.join(ns)}.{table}", "NoSuchTableException", 404
            )

        meta = await handle.table_metadata(table)
        if meta is None:
            return _iceberg_error(
                f"Table does not exist: {'.'.join(ns)}.{table}", "NoSuchTableException", 404
            )

        return JSONResponse({
            "metadata-location": meta["metadata-location"],
            "metadata": meta["metadata"],
            "config": {"scan-planning-mode": "server"},
        })

    @router.get(f"{prefix_path}/namespaces/{{namespace}}/views")
    async def list_views(request: Request, namespace: str):
        backend = request.app.state.backend
        ns = _decode_namespace(namespace)
        if len(ns) != 1:
            return _iceberg_error(
                f"Namespace does not exist: {'.'.join(ns)}", "NoSuchNamespaceException", 404
            )
        handle = await backend.get(ns[0])
        if handle is None:
            return _iceberg_error(
                f"Namespace does not exist: {'.'.join(ns)}", "NoSuchNamespaceException", 404
            )

        return JSONResponse({"identifiers": []})

    return router
