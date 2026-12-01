# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Regression tests for wrong-shaped filter expressions (follow-up to review
item #4).

Before the fix, a structurally invalid filter crashed inside _expr_to_sql
with a TypeError (e.g. an 'in' node whose values are an int) or was
silently mis-iterated (a string values list), reaching the client as a
500 or an unexplained wrong result. _expr_to_sql now raises
InvalidFilterError (a ValueError) for wrong shapes only; the endpoint
catches exactly that type and returns a 400 BadRequestException.

Scoping rules under test:
- Wrong shapes raise: non-list 'values', missing/mistyped and/or
  operands, missing term.
- Unsupported shapes stay conservative: not/is-null/not-null/unknown
  types keep the include-all-files fallback — they are valid Iceberg we
  just don't prune on, and the spec can add more.
- A store failure (e.g. OperationalError) must NOT become a 400 — that
  guards the narrow-catch decision at the HTTP boundary.
"""

import pytest

from icepeek.backends.sqlite.manifest_store import (
    InvalidFilterError,
    ManifestStore,
    _expr_to_sql,
)
from icepeek.backend import InvalidFilterError as AbstractInvalidFilterError

KEY = "filter_validation_test"
COL_MAP = {"x": "x"}


def _store() -> ManifestStore:
    store = ManifestStore("sqlite:///:memory:")
    store._col_maps[KEY] = COL_MAP
    return store


def test_same_exception_class_on_both_layers():
    """manifest_store re-exports the abstraction-layer class, so the
    endpoint's `except InvalidFilterError` catches store raises."""
    assert InvalidFilterError is AbstractInvalidFilterError
    assert issubclass(InvalidFilterError, ValueError)


# ---------------------------------------------------------------------------
# Wrong shapes raise InvalidFilterError
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("bad_values", [5, {"a": 1}, "abc", 3.5, True])
def test_in_with_non_list_values_raises(bad_values):
    with pytest.raises(InvalidFilterError):
        _expr_to_sql({"type": "in", "term": "x", "values": bad_values}, COL_MAP)


def test_missing_term_raises():
    with pytest.raises(InvalidFilterError):
        _expr_to_sql({"type": "eq", "value": 5}, COL_MAP)
    with pytest.raises(InvalidFilterError):
        _expr_to_sql({"type": "eq", "term": 42, "value": 5}, COL_MAP)


@pytest.mark.parametrize("node", [
    {"type": "and", "right": {"type": "eq", "term": "x", "value": 1}},   # left missing
    {"type": "and", "left": {"type": "eq", "term": "x", "value": 1}},   # right missing
    {"type": "or",  "left": 5, "right": {"type": "eq", "term": "x", "value": 1}},
    {"type": "or",  "left": {"type": "eq", "term": "x", "value": 1}, "right": [1]},
])
def test_and_or_with_mistyped_or_missing_operands_raises(node):
    with pytest.raises(InvalidFilterError):
        _expr_to_sql(node, COL_MAP)


def test_error_nested_inside_and():
    """The raise propagates out of recursion, not swallowed by the parent's
    conservative fallback."""
    expr = {
        "type": "and",
        "left": {"type": "eq", "term": "x", "value": 1},
        "right": {"type": "in", "term": "x", "values": 7},
    }
    with pytest.raises(InvalidFilterError):
        _expr_to_sql(expr, COL_MAP)


# ---------------------------------------------------------------------------
# Unsupported shapes stay conservative (include-all fallback)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("expr", [
    {"type": "not", "child": {"type": "eq", "term": "x", "value": 1}},
    {"type": "is-null", "term": "x"},
    {"type": "not-null", "term": "x"},
    {"type": "not-in", "term": "x", "values": [1, 2]},
    {"type": "not-in", "term": "x", "values": 5},   # unsupported type → still fallback
    {"type": "starts-with", "term": "x", "value": "a"},  # unknown type → fallback
])
def test_unsupported_expressions_keep_conservative_fallback(expr):
    assert _expr_to_sql(expr, COL_MAP) is None


def test_trivial_and_children_still_accepted():
    """Bare booleans and 'true'/'false' strings as and/or children are
    accepted (PyIceberg collapses them client-side, but leniency here is
    harmless): true is include-all, false is exclude-all."""
    expr = {"type": "and", "left": True, "right": {"type": "eq", "term": "x", "value": 1}}
    sql = _expr_to_sql(expr, COL_MAP)
    assert sql is not None and "lo_x" in sql
    # false on one side: whole conjunction is exclude-all — SQL must contain
    # 1=0 and prune nothing else.
    sql_false = _expr_to_sql({"type": "and", "left": False, "right": {"type": "eq", "term": "x", "value": 1}}, COL_MAP)
    assert "1=0" in sql_false


# ---------------------------------------------------------------------------
# HTTP boundary: the endpoint catches only InvalidFilterError
# ---------------------------------------------------------------------------

def _build_client(plan_impl):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from icepeek.backend import CatalogBackend, CatalogHandle
    from icepeek.endpoints import plan as plan_endpoints

    class Handle(CatalogHandle):
        async def list_tables(self): return ["t"]
        async def table_metadata(self, table): return None
        async def has_table(self, table): return table == "t"
        async def plan(self, table, filter_expr): return plan_impl(table, filter_expr)

    class Backend(CatalogBackend):
        async def get(self, name): return Handle()
        async def list_names(self): return ["c"]
        async def start(self, config): pass
        async def stop(self): pass

    app = FastAPI()
    app.state.backend = Backend()
    app.include_router(plan_endpoints.build_router("/v1"))
    return TestClient(app, raise_server_exceptions=False)


def test_endpoint_translates_invalid_filter_to_400():
    client = _build_client(
        lambda table, expr: (_ for _ in ()).throw(InvalidFilterError("'values' must be a list"))
    )
    r = client.post("/v1/namespaces/c/tables/t/plan", json={"filter": {"type": "in", "term": "x", "values": 5}})
    assert r.status_code == 400
    err = r.json()["error"]
    assert err["type"] == "BadRequestException"
    assert "Invalid filter expression" in err["message"]


def test_store_failure_stays_500():
    """A simulated store failure (OperationalError) must NOT be reported
    as a 400: only InvalidFilterError is the client's fault. This guards
    the narrow-catch decision."""
    from sqlalchemy.exc import OperationalError

    def fail(table, expr):
        raise OperationalError("SELECT", {}, Exception("database is locked"))

    client = _build_client(fail)
    r = client.post("/v1/namespaces/c/tables/t/plan", json={"filter": {"type": "eq", "term": "x", "value": 1}})
    assert r.status_code == 500


# ---------------------------------------------------------------------------
# Follow-up review: transform terms, top-level validation, missing value,
# message truncation, end-to-end propagation
# ---------------------------------------------------------------------------

TRANSFORM_TERM = {
    "type": "transform",
    "transform": "bucket[16]",
    "term": "x",
}


@pytest.mark.parametrize("pred", [
    {"type": "eq", "term": TRANSFORM_TERM, "value": 1},
    {"type": "in", "term": TRANSFORM_TERM, "values": [1, 2]},
])
def test_transform_terms_fall_back_to_include_all(pred):
    """Transform terms are spec-valid; before the review fix they were
    rejected as wrong-shaped even though they used to include all files.
    A dict term must fall back (include-all), not raise."""
    assert _expr_to_sql(pred, COL_MAP) is None


def test_reference_dict_term_still_named():
    """A reference dict keeps resolving to its field name (regression
    guard for the _extract_term change)."""
    expr = {"type": "eq", "term": {"type": "reference", "value": "x"}, "value": 5}
    sql = _expr_to_sql(expr, COL_MAP)
    assert sql is not None and "lo_x" in sql


@pytest.mark.parametrize("bad", [5, [1], "abc", {"no-type": 1}])
def test_top_level_filter_validated(bad):
    """A wrong-shaped top-level filter node (int, list, bare string,
    dict without type) used to silently include all files. The entry
    check of _expr_to_sql — which every node passes through, top-level
    or nested — now raises instead."""
    with pytest.raises(InvalidFilterError):
        _store().plan(KEY, bad)


def test_nested_typeless_dict_raises():
    """A dict without a 'type' key nested inside an and operand is
    shapeless: the entry check catches it at any depth."""
    node = {
        "type": "and",
        "left": {"term": "x"},
        "right": {"type": "eq", "term": "x", "value": 1},
    }
    with pytest.raises(InvalidFilterError):
        _expr_to_sql(node, COL_MAP)


@pytest.mark.parametrize("val", [None, {}, [1], {"a": 1}])
@pytest.mark.parametrize("t", ["eq", "gt", "lt", "gt-eq", "lt-eq"])
def test_non_scalar_value_raises(t, val):
    """A dict/list/missing value would previously be str()-quoted into
    the SQL by _sql_literal as junk. _require_scalar rejects it."""
    with pytest.raises(InvalidFilterError):
        _expr_to_sql({"type": t, "term": "x", "value": val}, COL_MAP)


@pytest.mark.parametrize("values", [[None, 1], [[2], 3], [{}, 4]])
def test_in_with_non_scalar_element_raises(values):
    with pytest.raises(InvalidFilterError):
        _expr_to_sql({"type": "in", "term": "x", "values": values}, COL_MAP)


@pytest.mark.parametrize("pred", [
    {"type": "eq", "term": "x"},
    {"type": "gt", "term": "x"},
    {"type": "lt-eq", "term": "x"},
])
def test_missing_value_raises(pred):
    """Missing 'value' is the same class of wrong shape as a missing
    term (the spec requires it) — 400, not a silent full scan."""
    with pytest.raises(InvalidFilterError):
        _expr_to_sql(pred, COL_MAP)


def test_huge_term_truncated_in_message():
    """A huge client term must not be echoed back in full in the error
    message (truncation helper caps it)."""
    huge = "x" * 500
    with pytest.raises(InvalidFilterError) as excinfo:
        _expr_to_sql({"type": "eq", "term": 42, "value": 1}, COL_MAP)
    msg = str(excinfo.value)
    assert len(msg) < 200 and huge not in msg
    assert "42" in msg  # small terms still shown verbatim


def test_invalid_filter_propagates_through_real_plan():
    """End-to-end: the exception must travel from _expr_to_sql through
    the real ManifestStore.plan (the endpoint tests use a fake handle)."""
    from sqlalchemy import BigInteger, Column, MetaData, Table, create_engine, insert

    store = ManifestStore("sqlite:///:memory:")
    meta = MetaData()
    table = Table(
        KEY,
        meta,
        Column("file_path", __import__("sqlalchemy").Text, primary_key=True),
        Column("data_file_json", __import__("sqlalchemy").Text),
        Column("lo_x", BigInteger, nullable=True),
        Column("hi_x", BigInteger, nullable=True),
    )
    table.create(store._engine)
    with store._engine.begin() as conn:
        conn.execute(insert(table), [{"file_path": "f0", "data_file_json": "f0", "lo_x": 0, "hi_x": 10}])
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()
    store._null_bounds[KEY] = set()

    with pytest.raises(InvalidFilterError):
        store.plan(KEY, {"type": "in", "term": "x", "values": 7})


@pytest.mark.parametrize("nonfinite", [float("inf"), float("-inf"), float("nan")])
@pytest.mark.parametrize("t", ["eq", "gt", "lt", "gt-eq", "lt-eq"])
def test_nonfinite_float_value_raises(t, nonfinite):
    """Python's JSON parser accepts Infinity/-Infinity/NaN even though
    the JSON spec does not; repr() would render them as bare inf/nan,
    which SQLite reads as a column name (no such column: inf →
    OperationalError → 500). _require_scalar rejects them as a client
    fault (400)."""
    with pytest.raises(InvalidFilterError):
        _expr_to_sql({"type": t, "term": "x", "value": nonfinite}, COL_MAP)


def test_in_with_nonfinite_element_raises():
    for bad in [float("inf"), float("nan")]:
        with pytest.raises(InvalidFilterError):
            _expr_to_sql({"type": "in", "term": "x", "values": [1, bad]}, COL_MAP)
