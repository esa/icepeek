# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Regression tests for review item #2: a failed ingest must not leave a
"phantom" table.

Before the fix, load_table populated col_map (and dropped/recreated an
empty physical SQL table) before reading manifest entries; when
_read_manifest_entries failed it logged a warning and returned, leaving
has_table() == True (it only checks col_map) with zero ingested rows.
plan() then answered with an empty file list — silently wrong results
instead of a 404 from the plan endpoint (which checks has_table first).

The fix rolls back all partial load state (_unload_table): the per-table
Python maps and the empty physical table. A failed table is invisible to
has_table(), so the endpoint 404s, and since _persist_table_version is
only reached on success, hot-reload still sees the table as changed and
retries it on the next tick.
"""

from icepeek.backends.sqlite.manifest_store import (
    ManifestStore,
    _read_non_overlapping,
)

KEY = "phantom_test"


def _metadata_dict():
    """Minimal valid TableMetadataV2 whose snapshot's manifest-list points
    at a nonexistent Avro file — ingest always fails at manifest reading."""
    return {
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


def _assert_no_phantom(store: ManifestStore):
    """Every trace of the table must be gone after a failed load."""
    assert not store.has_table(KEY), "phantom: col_map survived a failed ingest"
    assert not store._has_physical_table(KEY), "phantom: empty physical table survived"
    assert KEY not in store._col_maps
    assert KEY not in store._non_overlapping
    assert KEY not in store._null_bounds
    assert KEY not in store._part_maps
    # No persisted version either, so hot-reload still sees the table as
    # changed and retries the ingest on the next tick. (A failed load
    # never persists one, but _unload_table deletes the row anyway in case
    # it predates the failure — e.g. a reused persistent database.)
    assert KEY not in store.table_versions()


def test_unload_table_deletes_stale_persisted_rows():
    """_unload_table must be self-contained on a reused database: rows in
    _icepeek_table_versions and _icepeek_non_overlapping that predate the
    failure (a prior successful load, then a reload whose manifest read
    fails) must go too. They are unreachable for an unloaded table today
    (both are only read on the reload=False path, after the physical
    table is confirmed to exist) and a later successful ingest replaces
    them anyway — but a self-contained unload shouldn't leave them
    behind."""
    store = ManifestStore("sqlite:///:memory:")
    # Simulate pre-existing persisted rows from a previous successful load.
    from icepeek.backends.sqlite.manifest_store import (
        _persist_non_overlapping,
        _persist_table_version,
    )
    _persist_table_version(store._engine, KEY, "file:///tmp/old-metadata.json")
    _persist_non_overlapping(store._engine, KEY, {"x"})
    assert KEY in store.table_versions()
    assert _read_non_overlapping(store._engine, KEY) == {"x"}

    store.load_table(KEY, _metadata_dict(), "file:///tmp/metadata.json")
    _assert_no_phantom(store)  # includes: versions row gone
    assert _read_non_overlapping(store._engine, KEY) == set()


def test_failed_manifest_read_leaves_no_phantom():
    """The direct review #2 case: manifest reading fails after schema
    parsing succeeded (col_map populated, empty physical table created)."""
    store = ManifestStore("sqlite:///:memory:")
    # Must not raise: the failure is logged and the partial state rolled back.
    store.load_table(KEY, _metadata_dict(), "file:///tmp/metadata.json")
    _assert_no_phantom(store)


def test_reload_false_fallthrough_failure_leaves_no_phantom():
    """The reload=False fall-through path (review #1) hits the same
    failure: no physical table exists, so it ingests from scratch,
    fails at manifest reading, and must not leave the freshly created
    empty physical table behind."""
    store = ManifestStore("sqlite:///:memory:")
    assert not store._has_physical_table(KEY)  # the fall-through precondition
    store.load_table(KEY, _metadata_dict(), reload=False)
    _assert_no_phantom(store)


def test_failed_load_does_not_shadow_a_later_successful_one():
    """A failed load must leave the store in a state where the same key can
    be loaded again (hot-reload's retry path): the dropped-and-recreated
    state maps must not block or corrupt a subsequent attempt. The second
    load also fails (the fixture's manifest-list never exists), but the
    point is that a second full attempt runs and still leaves no phantom —
    no stale KeyError/TypeError from half-present state."""
    store = ManifestStore("sqlite:///:memory:")
    store.load_table(KEY, _metadata_dict(), "file:///tmp/metadata.json")
    assert not store.has_table(KEY)
    # Second attempt on the same key: exercises _make_sql_table's
    # MetaData.remove path for the re-created Table object.
    store.load_table(KEY, _metadata_dict(), "file:///tmp/metadata.json")
    _assert_no_phantom(store)
