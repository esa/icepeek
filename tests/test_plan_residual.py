# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Every task carries `residual-filter: true` (bare boolean). The field is
optional in the REST spec, but the Java client (Spark) turns a missing one
into a null Expression and throws a NullPointerException in
ResidualEvaluator.residualFor on partitioned tables, so it must be sent.
The bare-boolean form is what PyIceberg's validator accepts.
"""

import pytest
from fastapi.testclient import TestClient

from test_plan_bad_request import _build_app


def test_residual_filter_is_always_sent_as_true():
    client = TestClient(_build_app())
    for body in ({}, {"filter": {"type": "eq", "term": "x", "value": 5}}):
        r = client.post("/v1/namespaces/c/tables/t/plan", json=body)
        assert r.status_code == 200
        for task in r.json()["file-scan-tasks"]:
            assert task["residual-filter"] is True


def test_residual_filter_omitted_when_configured_null():
    from test_plan_bad_request import _PlanStubHandle, _StubBackend

    class _NullHandle(_PlanStubHandle):
        @property
        def residual_filter_value(self) -> str:
            return "null"

    class _Backend(_StubBackend):
        async def get(self, name):
            return _NullHandle()

    app = _build_app()
    app.state.backend = _Backend()
    client = TestClient(app)
    r = client.post("/v1/namespaces/c/tables/t/plan", json={})
    assert r.status_code == 200
    tasks = r.json()["file-scan-tasks"]
    assert tasks
    for task in tasks:
        assert "residual-filter" not in task


def test_config_residual_filters_value():
    from pydantic import ValidationError
    from icepeek.settings import CatalogEntry

    assert CatalogEntry(name="c", base_path="/x").residual_filters_value == "true"
    e = CatalogEntry.model_validate({"name": "c", "base_path": "/x", "residual-filters_value": "null"})
    assert e.residual_filters_value == "null"
    with pytest.raises(ValidationError):
        CatalogEntry.model_validate({"name": "c", "base_path": "/x", "residual-filters_value": "false"})


def test_pyiceberg_parses_response_with_residual_true():
    from pyiceberg.catalog.rest.scan_planning import PlanCompleted
    from pyiceberg.expressions import AlwaysTrue

    payload = {
        "status": "completed",
        "file-scan-tasks": [{
            "data-file": {
                "content": "data",
                "file-path": "file:///x.parquet",
                "file-format": "parquet",
                "spec-id": 0,
                "partition": [],
                "file-size-in-bytes": 1,
                "record-count": 1,
            },
            "residual-filter": True,
        }],
        "delete-files": [],
    }
    plan = PlanCompleted.model_validate(payload)
    rt = plan.file_scan_tasks[0]
    assert rt.residual_filter == AlwaysTrue()
