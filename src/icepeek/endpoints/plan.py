# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
POST /v1/{prefix?}/namespaces/{namespace}/tables/{table}/plan

Server-side scan planning backed by the preloaded ManifestStore.
Translates the Iceberg filter expression to SQL and returns only matching
file tasks — no Avro is read at query time.
"""

from __future__ import annotations

import json

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from ..backend import InvalidFilterError
from .errors import _iceberg_error as _err, _decode_namespace


def build_router(prefix_path: str) -> APIRouter:
    router = APIRouter()

    @router.post(f"{prefix_path}/namespaces/{{namespace}}/tables/{{table}}/plan")
    async def submit_plan(namespace: str, table: str, request: Request):
        backend = request.app.state.backend
        ns = _decode_namespace(namespace)
        handle = await backend.get(ns[0]) if len(ns) == 1 else None
        if handle is None or not await handle.has_table(table):
            return _err(f"Table does not exist: {'.'.join(ns)}.{table}", "NoSuchTableException", 404)

        body: dict
        try:
            parsed = await request.json()
        except ValueError as exc:
            # ValueError covers both json.JSONDecodeError (malformed JSON)
            # and UnicodeDecodeError (body bytes not valid UTF-8, raised by
            # the decode step request.json() runs before parsing) — either
            # way the body is unusable, so 400, not a 500.
            return _err(f"Malformed JSON in request body: {exc}", "BadRequestException", 400)
        if not isinstance(parsed, dict):
            return _err(
                f"Request body must be a JSON object, got {type(parsed).__name__}",
                "BadRequestException", 400,
            )
        body = parsed
        filter_expr = body.get("filter")   # None → all files; True/False/dict → pruned

        file_jsons: list[str]
        try:
            file_jsons = await handle.plan(table, filter_expr)
        except InvalidFilterError as exc:
            # Wrong-shaped filter: the client's fault → 400. Narrow catch
            # only: a SQLite OperationalError or a store bug must stay a
            # 500, not be misreported as a client error.
            return _err(f"Invalid filter expression: {exc}", "BadRequestException", 400)

        # RESTFileScanTask: {data-file: RESTDataFile, delete-file-references?: [int], residual-filter?: Expression}
        # PlanCompleted:    {status, file-scan-tasks: [...], delete-files: [...]}
        # residual-filter content is per-catalog config (residual-filters_value):
        #   "true" (default) -> bare JSON boolean true on every task
        #   "null"           -> element omitted (spec: optional)
        # Clients differ (see README "Behaviour of residual-filters"): Spark
        # NPEs without it, iceberg-core trusts `true` and skips re-filtering.
        # The bare boolean (not {"type": "true"}) is what PyIceberg's
        # BooleanExpression validator accepts. `true` over-claims: pruning is
        # file-level on min/max bounds.
        send_true = handle.residual_filter_value == "true"
        tasks = []
        for f in file_jsons:
            task = {"data-file": json.loads(f)}
            if send_true:
                task["residual-filter"] = True
            tasks.append(task)

        return JSONResponse({
            "status": "completed",
            "file-scan-tasks": tasks,
            "delete-files": [],
        })

    @router.get(f"{prefix_path}/namespaces/{{namespace}}/tables/{{table}}/plan/{{plan_id}}")
    async def get_plan(namespace: str, table: str, plan_id: str):
        # We always respond synchronously in submit_plan, so no plan IDs are issued.
        return JSONResponse(
            status_code=404,
            content={"error": {
                "message": "No async plan exists — all plans complete synchronously",
                "type": "NoSuchPlanException",
                "code": 404,
            }},
        )

    return router
