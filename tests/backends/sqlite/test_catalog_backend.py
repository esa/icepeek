# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Unit tests for SqliteCatalogBackend. Covers what test_catalog_store_wiring.py
+ test_hot_reload.py + relevant parts of test_store_restart.py covered
against CatalogRegistry/StoreRegistry/hot_reload.reconcile — now against
the unified backend. Uses fabricated (non-Iceberg) metadata.json files
containing just "{}" for the reconcile-loop tests: _build_catalog()/
_load_table() only need valid JSON to resolve a metadata_location, and
ManifestStore.load_table() gracefully no-ops on a metadata dict with no
"current-snapshot-id" — so a real (memory-mode, cheap) store can be built
and swapped in without needing real Iceberg/Avro data. Fully self-contained;
no live server or real dataset needed. The one test in this suite that did
need a real on-disk table (test_reconcile_corrects_a_stale_reuse_if_fresh_pickup)
has moved to e2e/test_catalog_backend_reconcile.py.

A catalog is now one flat namespace (the catalog name itself), so a table
is addressed by name alone — no namespace tuple involved anywhere here.
"""

import asyncio

from sqlalchemy import text

from icepeek.backends.sqlite.catalog_backend import SqliteCatalogBackend, _SqliteCatalogEntry
from icepeek.settings import AppConfig, CatalogEntry, TableEntry


def _make_entry(tmp_path, name="hats") -> CatalogEntry:
    """A catalog entry with exactly one explicit table, backed by a
    fabricated (non-Iceberg) metadata.json — enough for _build_catalog()
    to resolve a real, distinguishable metadata_location."""
    metadata_dir = tmp_path / "sales" / "orders" / "metadata"
    metadata_dir.mkdir(parents=True)
    (metadata_dir / "v1.metadata.json").write_text("{}")
    return CatalogEntry(
        name=name,
        base_path=tmp_path,
        tables=[TableEntry(name="orders", path="sales/orders")],
    )


def _table_key_location(tmp_path) -> str:
    return (tmp_path / "sales" / "orders" / "metadata" / "v1.metadata.json").as_uri()


def test_start_builds_one_catalog_entry_per_configured_catalog(tmp_path):
    entry = _make_entry(tmp_path)
    config = AppConfig(catalogs=[entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            handle = await backend.get("hats")
            assert handle is not None
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_get_returns_none_for_unknown_catalog():
    config = AppConfig(catalogs=[], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            assert await backend.get("no_such_catalog") is None
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_list_names_returns_every_loaded_catalog(tmp_path):
    entry = _make_entry(tmp_path)
    config = AppConfig(catalogs=[entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            assert await backend.list_names() == ["hats"]
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_handle_has_table_and_plan_for_a_table_with_no_snapshot(tmp_path):
    # The fabricated "{}" metadata has no current-snapshot-id, so
    # ManifestStore.load_table() no-ops on ingest but still registers the
    # table's schema-parse step... no: with no snapshot, load_table
    # returns before schema parsing too, so has_table() is correctly False.
    entry = _make_entry(tmp_path)
    config = AppConfig(catalogs=[entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            handle = await backend.get("hats")
            assert await handle.list_tables() == ["orders"]
            assert await handle.has_table("orders") is False
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_reconcile_is_noop_when_nothing_changed(tmp_path):
    entry = _make_entry(tmp_path)
    config = AppConfig(catalogs=[entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            entry_before = backend._catalogs["hats"]
            # The fabricated "{}" metadata has no current-snapshot-id, so
            # ManifestStore.load_table() returns before ever persisting a
            # table version (see manifest_store.py's early return when
            # manifest_list_path can't be resolved) -- table_versions() is
            # genuinely empty after start(). Seed the persisted version
            # directly so this store looks "already up to date" against the
            # fresh scan, mirroring how test_reconcile_rebuilds_when_table_versions_differ
            # seeds a stale one via the same raw-SQL mechanism.
            location = _table_key_location(tmp_path)
            with entry_before.store._engine.begin() as conn:
                conn.execute(
                    text(
                        "INSERT INTO _icepeek_table_versions (table_key, metadata_location) "
                        "VALUES ('orders', :loc)"
                    ),
                    {"loc": location},
                )
            backend._reconcile(config)
            assert backend._catalogs["hats"] is entry_before  # no rebuild
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_reconcile_rebuilds_when_table_versions_differ(tmp_path):
    entry = _make_entry(tmp_path)
    config = AppConfig(catalogs=[entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            entry_before = backend._catalogs["hats"]
            # Simulate the persisted version being stale.
            with entry_before.store._engine.begin() as conn:
                conn.execute(text(
                    "UPDATE _icepeek_table_versions SET metadata_location = 'file:///stale/v0.metadata.json'"
                ))
            backend._reconcile(config)
            assert backend._catalogs["hats"] is not entry_before
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_reconcile_removes_catalog_absent_from_config(tmp_path):
    entry = _make_entry(tmp_path)
    config = AppConfig(catalogs=[entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            assert "hats" in backend._catalogs
            backend._reconcile(AppConfig(catalogs=[], hot_reload_interval_seconds=0))
            assert "hats" not in backend._catalogs
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_reconcile_one_catalog_failure_does_not_block_others(tmp_path):
    # "bad" has no explicit tables and autoload=False, so _build_catalog()
    # never touches its (nonexistent) base_path during the scan phase — the
    # failure this test induces is isolated to the reconcile-one-catalog
    # step (existing.store.table_versions() raising), matching where that
    # particular per-catalog try/except lives. A scan-phase failure (e.g.
    # _build_catalog itself raising, as with an autoload name collision) is
    # isolated separately, one loop earlier in _reconcile — see
    # test_reconcile_scan_failure_does_not_block_others.
    class _RaisingStore:
        def table_versions(self):
            raise RuntimeError("boom")

    good_entry = _make_entry(tmp_path / "good", name="good")
    bad_entry = CatalogEntry(name="bad", base_path=tmp_path / "bad")
    config = AppConfig(catalogs=[bad_entry, good_entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        # Seed "bad" directly with a store that raises on table_versions();
        # "good" is left unseeded so reconcile treats it as brand-new.
        raising_store = _RaisingStore()
        backend._catalogs["bad"] = _SqliteCatalogEntry(catalog=None, store=raising_store)
        try:
            backend._reconcile(config)
            assert "good" in backend._catalogs
            assert backend._catalogs["bad"].store is raising_store  # unchanged: left in place
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_reconcile_scan_failure_does_not_block_others(tmp_path):
    # "bad" has two autoloaded subfolders resolving to the same leaf table
    # name — a collision that makes _build_catalog() itself raise during
    # the rescan phase, before any per-catalog reconcile step runs. That
    # must not prevent "good" from being reconciled in the same tick.
    for sub in ("sales", "marketing"):
        d = (tmp_path / "bad" / sub / "orders" / "metadata")
        d.mkdir(parents=True)
        (d / "v1.metadata.json").write_text("{}")

    good_entry = _make_entry(tmp_path / "good", name="good")
    bad_entry = CatalogEntry(name="bad", base_path=tmp_path / "bad", autoload=True)
    config = AppConfig(catalogs=[bad_entry, good_entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        try:
            backend._reconcile(config)
            assert "good" in backend._catalogs
            assert "bad" not in backend._catalogs
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_load_all_catalogs_skips_a_catalog_that_fails_without_affecting_others(tmp_path):
    for sub in ("sales", "marketing"):
        d = (tmp_path / "bad" / sub / "orders" / "metadata")
        d.mkdir(parents=True)
        (d / "v1.metadata.json").write_text("{}")

    good_entry = _make_entry(tmp_path / "good", name="good")
    bad_entry = CatalogEntry(name="bad", base_path=tmp_path / "bad", autoload=True)
    config = AppConfig(catalogs=[bad_entry, good_entry], hot_reload_interval_seconds=0)
    backend = SqliteCatalogBackend()

    async def _run():
        await backend.start(config)
        try:
            assert await backend.get("good") is not None
            assert await backend.get("bad") is None
        finally:
            await backend.stop()

    asyncio.run(_run())


def test_stop_when_never_started_is_noop():
    async def _run():
        backend = SqliteCatalogBackend()
        await backend.stop()  # must not raise

    asyncio.run(_run())
