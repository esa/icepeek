# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
SqliteCatalogBackend: the SQLite implementation of CatalogBackend. Owns
scanning Iceberg metadata (via iceberg_catalog), building/querying the
manifest store (via manifest_store.ManifestStore), and hot-reload
(scan-diff-rebuild orchestration here, generic timer mechanics delegated
to _HotReloadLoop) — all fully private to this class, per the design
spec.

Internal state is one dict, self._catalogs: dict[str, _SqliteCatalogEntry],
where an entry bundles the (IcebergCatalog, ManifestStore) pair for one
catalog name. A rebuild replaces one entry with a plain dict assignment —
atomic under the GIL — which is what makes a CatalogHandle fetched via
get() a self-consistent snapshot for the lifetime of one request, closing
the registry-swap race that existed when CatalogRegistry and StoreRegistry
were two independently-swapped registries.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ...backend import CatalogBackend, CatalogHandle
from ...iceberg_catalog import IcebergCatalog, _build_catalog
from ...settings import load_config
from .manifest_store import ManifestStore, table_key as make_key
from .store_paths import _new_store_url_for, _should_reload, _store_url_for
from .hot_reload import _HotReloadLoop

if TYPE_CHECKING:
    from ...settings import AppConfig, CatalogEntry

logger = logging.getLogger(__name__)


@dataclass
class _SqliteCatalogEntry:
    catalog: IcebergCatalog
    store: ManifestStore
    residual_filter_value: str = "true"


class _SqliteCatalogHandle(CatalogHandle):
    def __init__(self, entry: _SqliteCatalogEntry) -> None:
        self._catalog = entry.catalog
        self._store = entry.store
        self._residual_filter_value = entry.residual_filter_value

    @property
    def residual_filter_value(self) -> str:
        return self._residual_filter_value

    async def list_tables(self) -> list[str]:
        return list(self._catalog.tables)

    async def table_metadata(self, table: str) -> dict | None:
        meta = self._catalog.tables.get(table)
        if meta is None:
            return None
        return {"metadata-location": meta.metadata_location, "metadata": meta.metadata}

    async def has_table(self, table: str) -> bool:
        if table not in self._catalog.tables:
            return False
        return self._store.has_table(make_key(table))

    async def plan(self, table: str, filter_expr: Any) -> list[str]:
        return self._store.plan(make_key(table), filter_expr)


class SqliteCatalogBackend(CatalogBackend):
    def __init__(self) -> None:
        self._catalogs: dict[str, _SqliteCatalogEntry] = {}
        self._reload_loop: _HotReloadLoop | None = None

    async def get(self, name: str) -> CatalogHandle | None:
        entry = self._catalogs.get(name)
        return _SqliteCatalogHandle(entry) if entry is not None else None

    async def list_names(self) -> list[str]:
        return list(self._catalogs)

    async def start(self, config: "AppConfig") -> None:
        # Offloaded to an executor thread (same handoff pattern hot-reload
        # rebuilds already use) so this doesn't block the event loop for the
        # full ingest duration — the caller can still open the port and
        # serve /healthz while a slow initial load is in progress.
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._load_all_catalogs, config)

        self._reload_loop = _HotReloadLoop(config.hot_reload_interval_seconds, self._tick)
        self._reload_loop.start()

    def _load_all_catalogs(self, config: "AppConfig") -> None:
        candidates = set(config.non_overlapping_candidates) if config.non_overlapping_candidates else None
        mappings = [(m.origin, m.replacement) for m in config.path_mappings]
        for entry in config.catalogs:
            try:
                catalog = _build_catalog(entry)
                url = _store_url_for(config.store, entry.name)
                reload = _should_reload(config.store, entry.name)
                store = ManifestStore(url, path_mappings=mappings)
                self._ingest_all_tables(store, entry, catalog, candidates, reload=reload)
                self._catalogs[entry.name] = _SqliteCatalogEntry(catalog=catalog, store=store, residual_filter_value=entry.residual_filters_value)
            except Exception:
                logger.exception("Catalog %r failed to load — skipping", entry.name)
        logger.info("Loaded %d catalog(s): %s", len(self._catalogs), list(self._catalogs))

    async def stop(self) -> None:
        if self._reload_loop is not None:
            await self._reload_loop.stop()

    def _ingest_all_tables(
        self,
        store: ManifestStore,
        entry: "CatalogEntry",
        catalog: IcebergCatalog,
        candidates: set[str] | None,
        reload: bool,
    ) -> None:
        for name, meta in catalog.tables.items():
            store.load_table(
                make_key(name),
                meta.metadata,
                meta.metadata_location,
                entry.indexed_columns,
                candidates,
                reload=reload,
            )

    def _tick(self) -> None:
        try:
            config = load_config()
        except Exception as exc:
            logger.warning("Hot-reload: failed to parse config.yaml, will retry next tick: %s", exc)
            return
        self._reconcile(config)

    def _reconcile(self, config: "AppConfig") -> None:
        """Synchronous and blocking (filesystem scan, and Avro/SQL work for
        any catalog that needs rebuilding) — called via _HotReloadLoop's
        run_in_executor handoff. Safe to call directly in tests."""
        new_names = {entry.name for entry in config.catalogs}
        for removed in set(self._catalogs) - new_names:
            logger.info("Hot-reload: catalog %r removed from config — dropping", removed)
            self._catalogs.pop(removed, None)

        start = time.monotonic()
        fresh_catalogs: dict[str, IcebergCatalog] = {}
        for entry in config.catalogs:
            try:
                fresh_catalogs[entry.name] = _build_catalog(entry)
            except Exception:
                logger.exception("Hot-reload: failed to rescan catalog %r — leaving previous state in place", entry.name)
        elapsed_ms = (time.monotonic() - start) * 1000
        logger.info(
            "Hot-reload: rescanned %d catalog(s), %d table(s) total, in %.1f ms",
            len(fresh_catalogs), sum(len(c.tables) for c in fresh_catalogs.values()), elapsed_ms,
        )

        mappings = [(m.origin, m.replacement) for m in config.path_mappings]
        candidates = set(config.non_overlapping_candidates) if config.non_overlapping_candidates else None

        for entry in config.catalogs:
            fresh_catalog = fresh_catalogs.get(entry.name)
            if fresh_catalog is None:
                continue  # rescan already failed and was logged above
            try:
                self._reconcile_one_catalog(entry, fresh_catalog, config, mappings, candidates)
            except Exception:
                logger.exception("Hot-reload: failed to reconcile catalog %r — leaving previous state in place", entry.name)

    def _reconcile_one_catalog(
        self,
        entry: "CatalogEntry",
        fresh_catalog: IcebergCatalog,
        config: "AppConfig",
        mappings: list[tuple[str, str]],
        candidates: set[str] | None,
    ) -> None:
        fresh_versions = {
            make_key(name): meta.metadata_location
            for name, meta in fresh_catalog.tables.items()
        }

        existing = self._catalogs.get(entry.name)
        if existing is None:
            logger.info("Hot-reload: new catalog %r — building", entry.name)
            self._rebuild_catalog(entry, fresh_catalog, config, mappings, candidates)
            return

        if existing.store.table_versions() == fresh_versions:
            # No data change; still pick up a changed residual-filters_value
            # (a cheap setting, no rebuild needed) via one atomic swap.
            if existing.residual_filter_value != entry.residual_filters_value:
                logger.info("Hot-reload: catalog %r residual-filters_value -> %r", entry.name, entry.residual_filters_value)
                self._catalogs[entry.name] = _SqliteCatalogEntry(
                    catalog=existing.catalog, store=existing.store,
                    residual_filter_value=entry.residual_filters_value,
                )
            return  # nothing changed for this catalog

        logger.info("Hot-reload: catalog %r table list/versions changed — rebuilding", entry.name)
        self._rebuild_catalog(entry, fresh_catalog, config, mappings, candidates)

    def _rebuild_catalog(
        self,
        entry: "CatalogEntry",
        fresh_catalog: IcebergCatalog,
        config: "AppConfig",
        mappings: list[tuple[str, str]],
        candidates: set[str] | None,
    ) -> None:
        url = _new_store_url_for(config.store, entry.name)
        new_store = ManifestStore(url, path_mappings=mappings)
        self._ingest_all_tables(new_store, entry, fresh_catalog, candidates, reload=True)
        self._catalogs[entry.name] = _SqliteCatalogEntry(catalog=fresh_catalog, store=new_store, residual_filter_value=entry.residual_filters_value)
        logger.info("Hot-reload: catalog %r rebuilt (%d table(s))", entry.name, len(fresh_catalog.tables))
