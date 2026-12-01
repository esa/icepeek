# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
CatalogBackend / CatalogHandle: the abstraction endpoints and main.py use
instead of touching SQLite/SQLAlchemy concepts directly. Today the only
implementation is SqliteCatalogBackend (backends/sqlite/); build_backend()
is the seam where a future config-selected backend (e.g. Postgres) would
branch. See docs/superpowers/specs/2026-07-15-catalog-backend-abstraction-design.md.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .settings import AppConfig


class InvalidFilterError(ValueError):
    """A filter expression with a structurally wrong shape (e.g. an 'in'
    node whose values are not a list, a predicate with a non-string term,
    an and/or node with a missing or mistyped operand).

    Defined here, in the abstraction layer, so endpoints can catch it
    without importing the SQLite backend; ManifestStore raises it from
    _expr_to_sql.

    Distinct from *unsupported* expressions (not, is-null, not-null,
    unknown types): those are valid Iceberg we simply don't prune on, and
    keep the conservative include-all-files fallback. Only wrong shapes
    raise — the HTTP boundary translates them to a 400 so a client bug
    isn't hidden behind a slow full scan. Store failures (SQL errors,
    bugs) are NOT this and stay 500s."""


class CatalogHandle(ABC):
    """Everything one request needs for one resolved catalog, as a
    consistent snapshot — obtained once per request via
    CatalogBackend.get() and never re-resolved mid-request.

    A catalog is one flat namespace, so no method here takes a namespace
    parameter — the namespace was already consumed to select this handle
    via CatalogBackend.get()."""

    @abstractmethod
    async def list_tables(self) -> list[str]:
        """Table names in this catalog (not full identifiers)."""

    @abstractmethod
    async def table_metadata(self, table: str) -> dict | None:
        """{'metadata-location': str, 'metadata': dict} or None if the
        table doesn't exist."""

    @abstractmethod
    async def has_table(self, table: str) -> bool:
        """Whether this table both exists in the catalog and has a
        queryable manifest store entry — the single check that replaces
        the previous two-registry existence check in endpoints/plan.py."""

    @abstractmethod
    async def plan(self, table: str, filter_expr: Any) -> list[str]:
        """List of data_file_json strings matching filter_expr (the
        parsed 'filter' field of PlanTableScanRequest, or None for 'all
        files')."""


    @property
    def residual_filter_value(self) -> str:
        """Configured content of `residual-filter` in plan tasks: "true"
        or "null" (element omitted). Non-abstract so backends without the
        setting keep the default."""
        return "true"


class CatalogBackend(ABC):
    """The one thing app.state holds. Whether there's a background
    refresh loop at all, and how it works, is entirely this class's
    business — not exposed, not driven from outside."""

    @abstractmethod
    async def get(self, name: str) -> CatalogHandle | None:
        """Resolve one catalog by name — a catalog's name doubles as the
        single-level Iceberg namespace clients address it by."""

    @abstractmethod
    async def list_names(self) -> list[str]:
        """Names of every currently-loaded catalog — used to answer the
        top-level GET /namespaces (each catalog is one namespace)."""

    @abstractmethod
    async def start(self, config: "AppConfig") -> None:
        """Load initial state and start whatever background refresh
        mechanism (if any) this backend uses. Called once at process
        startup."""

    @abstractmethod
    async def stop(self) -> None:
        """Stop any background work and release resources. Called once
        at process shutdown."""


def build_backend(config: "AppConfig") -> CatalogBackend:
    """Factory: today unconditionally returns SqliteCatalogBackend. This
    is the seam for a future config-selected backend (e.g. Postgres)."""
    from .backends.sqlite import SqliteCatalogBackend
    return SqliteCatalogBackend()
