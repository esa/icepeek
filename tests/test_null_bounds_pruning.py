# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Regression tests for NULL-bound handling in ManifestStore pruning.

Iceberg semantics: a data file that has no lower/upper bound for a column may
contain any value, so it must be included in every plan that filters on that
column — never silently dropped by the range predicate. Before the fix, both
the standard range scan and the non-overlapping MAX-subquery fast path
returned only rows with non-NULL bounds.

Also covers fast-path qualification (_fast_path_disqualify_reason),
which is strict: any missing bound disqualifies the column, regardless of
where the partially-bounded file sits. NULL-tolerant fast-path SQL
benchmarked no faster than the standard range scan, so columns with
missing bounds are served by the standard path (which handles NULLs
exactly via its guards).
"""

from sqlalchemy import BigInteger, Column, MetaData, Table, create_engine, insert, text

from icepeek.backends.sqlite.manifest_store import (
    ManifestStore,
    _expr_to_sql,
    _fast_path_disqualify_reason,
)

KEY = "null_bounds_test"


def _make_store() -> ManifestStore:
    """ManifestStore with one physical SQL table for KEY and the internal
    maps plan() needs, populated by the caller."""
    store = ManifestStore("sqlite:///:memory:")
    return store


def _make_table(engine, lo_values, hi_values, file_paths=None):
    """Create the physical table for KEY with the given per-file (lo, hi)."""
    meta = MetaData()
    table = Table(
        KEY,
        meta,
        Column("file_path", __import__("sqlalchemy").Text, primary_key=True),
        Column("data_file_json", __import__("sqlalchemy").Text),
        Column("lo_x", BigInteger, nullable=True),
        Column("hi_x", BigInteger, nullable=True),
    )
    table.create(engine)
    rows = []
    for i, (lo, hi) in enumerate(zip(lo_values, hi_values)):
        path = file_paths[i] if file_paths else f"file-{i}.parquet"
        rows.append({"file_path": path, "data_file_json": path, "lo_x": lo, "hi_x": hi})
    with engine.begin() as conn:
        conn.execute(insert(table), rows)
    return table


def _plan_paths(store, expr):
    return sorted(store.plan(KEY, expr))


def _wire_null_bounds(store):
    """Mark column x as having missing bounds — plan() only emits IS NULL
    guards for columns in the per-table null-bounds set (computed at load
    time in production), so tests with NULL-bound files must wire it."""
    store._null_bounds[KEY] = {"x"}


# ---------------------------------------------------------------------------
# Range predicates must include NULL-bound files
# ---------------------------------------------------------------------------

def test_eq_includes_file_with_null_bounds():
    store = _make_store()
    _make_table(
        store._engine,
        lo_values=[0, 100, None],
        hi_values=[10, 110, None],
    )
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()  # standard range path
    _wire_null_bounds(store)

    # A value in file 1's range: must still include the NULL-bound file.
    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 5})
    assert matched == ["file-0.parquet", "file-2.parquet"]

    # A value no bounded file covers: NULL-bound file must still appear.
    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 50})
    assert matched == ["file-2.parquet"]


def test_lt_gt_includes_files_with_missing_bounds():
    store = _make_store()
    _make_table(
        store._engine,
        lo_values=[0, 100, 0],
        hi_values=[10, 110, None],  # file 2: missing upper bound only
    )
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()
    _wire_null_bounds(store)

    # gt: NULL hi bound means unbounded above — must be included for any value.
    matched = _plan_paths(store, {"type": "gt", "term": "x", "value": 1000})
    assert "file-2.parquet" in matched

    # lt: file with NULL lo bound is included by the lo IS NULL guard.
    matched = _plan_paths(store, {"type": "lt", "term": "x", "value": 5})
    assert "file-0.parquet" in matched  # genuinely matches
    assert "file-1.parquet" not in matched


def test_in_includes_file_with_null_bounds():
    store = _make_store()
    _make_table(
        store._engine,
        lo_values=[0, 100, None],
        hi_values=[10, 110, None],
    )
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()
    _wire_null_bounds(store)

    matched = _plan_paths(store, {"type": "in", "term": "x", "values": [5, 500]})
    assert matched == ["file-0.parquet", "file-2.parquet"]


def test_fast_path_eq_drops_file_with_null_bounds():
    """With the strict fast path, a column whose files miss bounds must NOT
    be qualified; the standard path serves it instead. This test forces the
    fast path to document the tradeoff: a file with no bounds is invisible
    to the strict fast-path SQL, which is precisely why qualification now
    disqualifies any column with missing bounds."""
    store = _make_store()
    _make_table(
        store._engine,
        lo_values=[0, 100, None],
        hi_values=[10, 110, None],
    )
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = {"x"}  # pretend qualified (tests the SQL)

    # Strict fast-path SQL matches only the fully-bounded file 0; the
    # NULL-bound file 2 is dropped. Correctness for it comes from the
    # standard path, which plan() uses once real qualification runs.
    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 5})
    assert matched == ["file-0.parquet"]

    # And real qualification indeed disqualifies this column, so plan()
    # falls back to the standard path, which keeps the NULL-bound file.
    assert _fast_path_disqualify_reason(store._engine, KEY, "x") is not None
    store._non_overlapping[KEY] = set()  # what load_table would pick
    _wire_null_bounds(store)
    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 5})
    assert matched == ["file-0.parquet", "file-2.parquet"]


# ---------------------------------------------------------------------------
# Fast-path qualification (_fast_path_disqualify_reason)
# ---------------------------------------------------------------------------

def test_qualifies_when_fully_bounded_non_overlapping():
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100], hi_values=[10, 110])
    assert _fast_path_disqualify_reason(store._engine, KEY, "x") is None


def test_disqualifies_with_single_missing_upper_bound_at_top():
    # File 2 has no upper bound, but even though its lo (1000) is above
    # every other hi (10, 110), strict qualification still disqualifies.
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, 1000], hi_values=[10, 110, None])
    reason = _fast_path_disqualify_reason(store._engine, KEY, "x")
    assert reason is not None and "upper bound" in reason


def test_disqualifies_with_single_missing_lower_bound_at_bottom():
    # File 2 has no lower bound; even though its hi (-100) is below every
    # other lo (0, 100), strict qualification still disqualifies.
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, None], hi_values=[10, 110, -100])
    reason = _fast_path_disqualify_reason(store._engine, KEY, "x")
    assert reason is not None and "lower bound" in reason


def test_disqualifies_when_missing_upper_bound_is_mid_range():
    # File 2 has no upper bound — under strict qualification that alone
    # disqualifies the column (and its lo 5 overlaps file 0 as well).
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, 5], hi_values=[10, 110, None])
    reason = _fast_path_disqualify_reason(store._engine, KEY, "x")
    assert reason is not None and "upper bound" in reason


def test_disqualifies_with_two_missing_upper_bounds():
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, 1000], hi_values=[10, None, None])
    reason = _fast_path_disqualify_reason(store._engine, KEY, "x")
    assert reason is not None and "upper bound" in reason


def test_disqualifies_when_missing_lower_bound_is_mid_range():
    # File 2 has no lower bound but its hi (105) overlaps file 1's range.
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, None], hi_values=[10, 110, 105])
    reason = _fast_path_disqualify_reason(store._engine, KEY, "x")
    assert reason is not None and "lower bound" in reason


def test_disqualifies_with_file_missing_both_bounds():
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, None], hi_values=[10, 110, None])
    reason = _fast_path_disqualify_reason(store._engine, KEY, "x")
    assert reason is not None and "lower bound" in reason


def test_disqualifies_on_overlapping_bounds():
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 5], hi_values=[10, 110])
    reason = _fast_path_disqualify_reason(store._engine, KEY, "x")
    assert reason is not None and "overlap" in reason


# ---------------------------------------------------------------------------
# End-to-end: strict fast path drops unbounded files; standard path keeps them
# ---------------------------------------------------------------------------

def test_plan_with_missing_upper_bound_falls_back_to_standard_path():
    """A column with a missing upper bound never qualifies for the fast
    path, so plan() serves it with the standard range scan, whose NULL
    guards keep the partially-bounded file in the result."""
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, 1000], hi_values=[10, 110, None])
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()  # strict qualification outcome
    _wire_null_bounds(store)

    # Value 1005 is only coverable by file 2's unbounded-above range.
    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 1005})
    assert matched == ["file-2.parquet"]

    # Value 999 matches file 1's range; file 2's range [1000, +inf)
    # cannot contain 999, so it is correctly excluded.
    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 999})
    assert matched == []


# ---------------------------------------------------------------------------
# Clean columns keep the compact original SQL (no IS NULL guards)
# ---------------------------------------------------------------------------

def test_clean_column_produces_guardless_sql():
    """Regression guard from the benchmark: a column with no missing bounds
    must get the original compact SQL — lo <= v AND hi >= v — with no IS
    NULL in it (the guards cost ~20% on clean tables)."""
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100], hi_values=[10, 110])
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()
    store._null_bounds[KEY] = set()  # load_table would compute: x is clean

    sql = _expr_to_sql({"type": "eq", "term": "x", "value": 5}, {"x": "x"}, set(), None, None, set())
    assert sql == "(lo_x <= 5 AND hi_x >= 5)"

    sql = _expr_to_sql({"type": "gt", "term": "x", "value": 5}, {"x": "x"}, set(), None, None, set())
    assert sql == "(hi_x > 5)"

    sql = _expr_to_sql({"type": "in", "term": "x", "values": [5, 500]}, {"x": "x"}, set(), None, None, set())
    assert sql == "((lo_x <= 5 AND hi_x >= 5) OR (lo_x <= 500 AND hi_x >= 500))"


def test_clean_fast_path_sql_has_no_null_guards():
    """A qualified (non-overlapping, fully bounded) column must keep the
    original fast-path SQL with no IS NULL in it."""
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100], hi_values=[10, 110])
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = {"x"}  # qualified: clean + non-overlapping
    store._null_bounds[KEY] = set()

    sql = _expr_to_sql(
        {"type": "eq", "term": "x", "value": 5},
        {"x": "x"}, {"x"}, f'"{KEY}"', None, set(),
    )
    assert "IS NULL" not in sql
    assert sql == f'(lo_x = (SELECT MAX(lo_x) FROM "{KEY}" WHERE lo_x <= 5) AND hi_x >= 5)'


# ---------------------------------------------------------------------------
# Stale persisted non-overlapping set (reload=False)
# ---------------------------------------------------------------------------

def test_stale_persisted_non_overlapping_with_null_bounds_is_dropped():
    """reload=False must not trust the persisted non-overlapping set: a
    column persisted as non-overlapping but actually having missing bounds
    would silently drop NULL-bound files on the fast path — the recompute
    safety net discards it."""
    from icepeek.backends.sqlite.manifest_store import _persist_non_overlapping, _read_non_overlapping

    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, None], hi_values=[10, 110, None])

    # Simulate a stale persisted set claiming x is non-overlapping — e.g.
    # written by an older code path before strict qualification existed.
    _persist_non_overlapping(store._engine, KEY, {"x"})
    assert "x" in _read_non_overlapping(store._engine, KEY)

    # reload=False: schema parsing requires a minimal metadata dict.
    from pyiceberg.table.metadata import TableMetadataV2
    metadata_dict = {
        "format-version": 2,
        "table-uuid": "0cb69b90-8526-11ee-b1b3-638729704cf8",
        "location": "file:///tmp/x",
        "last-updated-ms": 0,
        "last-column-id": 1,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "x", "required": False, "type": "long"},
        ]}],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 0,
        "current-snapshot-id": 12345,
        "snapshots": [{
            "snapshot-id": 12345,
            "timestamp-ms": 0,
            "sequence-number": 0,
            "manifest-list": "file:///tmp/nonexistent-avro-list.avro",
        }],
        "properties": {},
        "ref": {"main": {"snapshot-id": -1}},
    }
    TableMetadataV2.model_validate(metadata_dict)  # sanity: valid metadata

    store.load_table(KEY, metadata_dict, reload=False)

    # The stale entry is gone from the in-memory set and from the fast path:
    assert "x" not in store._non_overlapping.get(KEY, set())
    # And the null-bounds set was recomputed (x has missing bounds):
    assert store._null_bounds.get(KEY) == {"x"}
    # So a plan() now falls back to the guarded standard path and keeps
    # the NULL-bound file.
    store._col_maps[KEY] = {"x": "x"}
    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 5})
    assert matched == ["file-0.parquet", "file-2.parquet"]


def test_reload_false_without_physical_table_falls_through_to_ingest():
    """reload=False against a database that never ingested this table must
    not crash (OperationalError: no such table) nor take the catalog down:
    it falls through to a normal ingest. The manifest files here are fake,
    so ingest stops at manifest reading with a warning — but crucially
    load_table returns normally, and the missing-table path was exercised
    without touching the non-existent physical table."""
    store = _make_store()
    assert not store._has_physical_table(KEY)  # the regression precondition

    metadata_dict = {
        "format-version": 2,
        "table-uuid": "0cb69b90-8526-11ee-b1b3-638729704cf8",
        "location": "file:///tmp/x",
        "last-updated-ms": 0,
        "last-column-id": 1,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "x", "required": False, "type": "long"},
        ]}],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 0,
        "current-snapshot-id": 12345,
        "snapshots": [{
            "snapshot-id": 12345,
            "timestamp-ms": 0,
            "sequence-number": 0,
            "manifest-list": "file:///tmp/nonexistent-avro-list.avro",
        }],
        "properties": {},
    }

    # Must not raise, despite no physical table existing.
    store.load_table(KEY, metadata_dict, reload=False)


def test_plan_without_null_bounds_entry_guards_every_column():
    """A table with no null-bounds entry (e.g. a load_table code path that
    missed it) must get the conservative None — guards on every column —
    never an empty 'clean' set that silently drops NULL-bound files."""
    store = _make_store()
    _make_table(store._engine, lo_values=[0, 100, None], hi_values=[10, 110, None])
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()
    # Deliberately NO _null_bounds entry for KEY.
    assert KEY not in store._null_bounds

    matched = _plan_paths(store, {"type": "eq", "term": "x", "value": 5})
    assert matched == ["file-0.parquet", "file-2.parquet"]


# ---------------------------------------------------------------------------
# Mixed and/or expressions over a NULL-bound column
# ---------------------------------------------------------------------------

def test_and_or_mixed_expressions_over_null_bound_column():
    """AND/OR combinations must propagate the NULL guards through both
    branches: the NULL-bound file may contain any value, so it must
    survive an AND with a matching side, and an OR must union it in."""
    store = _make_store()
    # file 0: [0, 10], file 1: [100, 110], file 2: no bounds at all.
    _make_table(store._engine, lo_values=[0, 100, None], hi_values=[10, 110, None])
    store._col_maps[KEY] = {"x": "x"}
    store._non_overlapping[KEY] = set()
    _wire_null_bounds(store)

    # AND: gt -5 AND lt 100 — file 0 [0,10] matches; file 1 [100,110] does
    # not (its lo 100 fails the lt guard); file 2 (NULL bounds) may contain
    # any value, so it must be kept.
    matched = _plan_paths(store, {
        "type": "and",
        "left":  {"type": "gt", "term": "x", "value": -5},
        "right": {"type": "lt", "term": "x", "value": 100},
    })
    assert matched == ["file-0.parquet", "file-2.parquet"]

    # OR: file 1 matches the right branch alone; file 2 must still be
    # unioned in via the guards on both branches.
    matched = _plan_paths(store, {
        "type": "or",
        "left":  {"type": "eq", "term": "x", "value": 5},
        "right": {"type": "eq", "term": "x", "value": 105},
    })
    assert matched == ["file-0.parquet", "file-1.parquet", "file-2.parquet"]
